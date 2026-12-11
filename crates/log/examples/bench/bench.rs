#![allow(clippy::print_stdout)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::arch::x86_64::{_mm_lfence, _rdtsc};
use std::cell::Cell;
use std::fs::File;
use std::hint::black_box;
use std::io::{LineWriter, Write};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::Parser;
use core_affinity::CoreId;
use oc_log::{Consumer, Logger};

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

thread_local! {
    /// Allocations made by this thread.
    static ALLOCS: Cell<usize> = const { Cell::new(0) };
}

#[derive(Parser)]
struct Args {
    /// Only run scenarios whose name contains this.
    filter: Option<String>,
    /// Producer core, consumer core.
    #[arg(long, value_delimiter = ',', default_values_t = [2, 4])]
    cores: Vec<usize>,
    #[arg(long, default_value_t = 1_000_000)]
    iters: usize,
}

pub(crate) fn main() {
    let args = Args::parse();
    if cfg!(debug_assertions) {
        eprintln!("WARNING: unoptimized build");
    }
    assert_eq!(args.cores.len(), 2, "expected --cores producer,consumer");
    let consumer_core = args.cores[1];
    // Threads inherit affinity: spawn the global consumer pinned to its core,
    // then pin this thread to the producer core.
    assert!(core_affinity::set_for_current(CoreId { id: consumer_core }));
    oc_log::init_with(1 << 20, oc_alloc::Page::Base, File::create("/dev/null").unwrap());
    assert!(core_affinity::set_for_current(CoreId { id: args.cores[0] }));
    oc_log::init_thread();

    let input = Input {
        val_a: black_box(1),
        val_b: black_box(2),
        val_c: black_box(3),
        topic: black_box("abcdefghijklmnopqrstuvwxyz012345"),
        addr: black_box("127.0.0.1:8080".parse().unwrap()),
        errno: black_box(Some(104)),
    };
    let mut bench = Bench::new(args.iters, args.filter.clone());
    let (scenario, p50, p99, p999, p9999, max, allocs) =
        ("scenario (ns)", "p50", "p99", "p99.9", "p99.99", "max", "allocs");
    println!("{scenario:<58} {p50:>8} {p99:>8} {p999:>8} {p9999:>8} {max:>10} {allocs:>7}");

    // The instrument itself, then the clocks.
    bench.measure("rdtsc (floor)", args.iters, 1, |_| {}, || {});
    bench.measure(
        "SystemTime::now",
        args.iters,
        1,
        |_| {},
        || {
            black_box(SystemTime::now());
        },
    );
    bench.measure(
        "SystemTime::now x10",
        args.iters / 10,
        10,
        |_| {},
        || {
            for _ in 0..10 {
                black_box(SystemTime::now());
            }
        },
    );
    bench.measure(
        "minstant::Instant::now",
        args.iters,
        1,
        |_| {},
        || {
            black_box(minstant::Instant::now());
        },
    );
    bench.measure(
        "minstant::Instant::now x10",
        args.iters / 10,
        10,
        |_| {},
        || {
            for _ in 0..10 {
                black_box(minstant::Instant::now());
            }
        },
    );

    // Success path only: drain between batches on this thread.
    for payload in Payload::ALL {
        let (mut logger, mut consumer) = Logger::new(1 << 20);
        let mut out = String::with_capacity(1 << 20);
        let mut i = 0;
        let allocs = bench.measure(
            &format!("log {} [no consumer]", payload.name()),
            args.iters,
            1,
            |n| {
                if n.is_multiple_of(1024) {
                    consumer.drain(&minstant::Anchor::new(), &mut out);
                    out.clear();
                }
            },
            || {
                payload.log(&mut logger, i, &input);
                i += 1;
            },
        );
        assert_eq!(allocs, 0);
    }

    // Ten calls per sample, for finer resolution than one TSC step.
    for payload in [Payload::Empty, Payload::Ints] {
        let (mut logger, mut consumer) = Logger::new(1 << 20);
        let mut out = String::with_capacity(1 << 20);
        let mut i = 0;
        let allocs = bench.measure(
            &format!("log {} x10 [no consumer]", payload.name()),
            args.iters / 10,
            10,
            |n| {
                if n.is_multiple_of(512) {
                    consumer.drain(&minstant::Anchor::new(), &mut out);
                    out.clear();
                }
            },
            || {
                for _ in 0..10 {
                    payload.log(&mut logger, i, &input);
                    i += 1;
                }
            },
        );
        assert_eq!(allocs, 0);
    }

    // The normal case: one record from a hot producer every 1.5ms, with the
    // consumer sleeping when idle as the `init` consumer does, so it has woken
    // and drained the previous record before the next one.
    {
        let pause_ticks = (bench.tsc.ticks_per_ns * 1.5e6) as u64;
        let (mut logger, consumer) = Logger::new(1 << 20);
        let drainer =
            Drainer::spawn(consumer, consumer_core, Idle::Sleep(Duration::from_millis(1)));
        let mut i = 0;
        let allocs = bench.measure(
            "log 4 ints [1 per 1.5ms, sleeping consumer]",
            args.iters / 100,
            1,
            |_| {
                let start = Tsc::now();
                while Tsc::now() - start < pause_ticks {}
            },
            || {
                Payload::Ints.log(&mut logger, i, &input);
                i += 1;
            },
        );
        drainer.stop();
        assert_eq!(allocs, 0);
    }

    // The same through the thread-local path: one TLS load and a null check
    // more per record, drained by the global consumer thread (unpinned).
    {
        let pause_ticks = (bench.tsc.ticks_per_ns * 1.5e6) as u64;
        let mut i = 0;
        let allocs = bench.measure(
            "tls log 4 ints [1 per 1.5ms, global sleeping consumer]",
            args.iters / 100,
            1,
            |_| {
                let start = Tsc::now();
                while Tsc::now() - start < pause_ticks {}
            },
            || {
                oc_log::info!(%i, a = %input.val_a, b = %input.val_b, c = %input.val_c, "Tick");
                i += 1;
            },
        );
        assert_eq!(allocs, 0);
    }

    // Consumer spinning on another core. The producer outruns it, so this is
    // a mix of the success and drop paths under worst-case cache traffic.
    for payload in Payload::ALL {
        let (mut logger, consumer) = Logger::new(1 << 20);
        let drainer = Drainer::spawn(consumer, consumer_core, Idle::Spin);
        let mut i = 0;
        let allocs = bench.measure(
            &format!("log {} [spinning consumer, overloaded]", payload.name()),
            args.iters,
            1,
            |_| {},
            || {
                payload.log(&mut logger, i, &input);
                i += 1;
            },
        );
        drainer.stop();
        assert_eq!(allocs, 0);
    }

    // Hot loop against an overloaded consumer, ten calls per sample, explicit
    // and thread-local forms side by side.
    {
        let (mut logger, consumer) = Logger::new(1 << 20);
        let drainer = Drainer::spawn(consumer, consumer_core, Idle::Spin);
        let mut i = 0;
        let allocs = bench.measure(
            "log 4 ints x10 [spinning consumer, overloaded]",
            args.iters / 10,
            10,
            |_| {},
            || {
                for _ in 0..10 {
                    Payload::Ints.log(&mut logger, i, &input);
                    i += 1;
                }
            },
        );
        drainer.stop();
        assert_eq!(allocs, 0);
    }
    {
        let mut i = 0;
        let allocs = bench.measure(
            "tls log 4 ints x10 [global consumer, overloaded]",
            args.iters / 10,
            10,
            |_| {},
            || {
                for _ in 0..10 {
                    oc_log::info!(%i, a = %input.val_a, b = %input.val_b, c = %input.val_c, "Tick");
                    i += 1;
                }
            },
        );
        assert_eq!(allocs, 0);
    }

    // Drop path only: nobody drains, so fill the ring first.
    {
        let (mut logger, _consumer) = Logger::new(1 << 16);
        for i in 0..(1 << 16) / 8 {
            Payload::Ints.log(&mut logger, i, &input);
        }
        let mut i = 0;
        let allocs = bench.measure(
            "log 4 ints [ring full, dropping]",
            args.iters,
            1,
            |_| {},
            || {
                Payload::Ints.log(&mut logger, i, &input);
                i += 1;
            },
        );
        assert_eq!(allocs, 0);
    }

    // Sparse logging from a thread whose cache is full of other data.
    {
        let (mut logger, consumer) = Logger::new(1 << 20);
        let drainer = Drainer::spawn(consumer, consumer_core, Idle::Spin);
        let mut thrash = Thrash(vec![0; 8 << 20]);
        let mut i = 0;
        let allocs = bench.measure(
            "log 4 ints [cold cache, spinning consumer]",
            args.iters / 50,
            1,
            |_| thrash.run(),
            || {
                Payload::Ints.log(&mut logger, i, &input);
                i += 1;
            },
        );
        drainer.stop();
        assert_eq!(allocs, 0);
    }

    // Baseline: what `println!` does (lock, line buffer, one write per line).
    {
        let stdout = Mutex::new(LineWriter::new(File::create("/dev/null").unwrap()));
        let mut i = 0u64;
        bench.measure(
            "println-like Mutex<LineWriter<File>> 4 ints",
            args.iters,
            1,
            |_| {},
            || {
                let ts = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
                let (secs, nanos) = (ts.as_secs(), ts.subsec_nanos());
                let (val_a, val_b, val_c) = (input.val_a, input.val_b, input.val_c);
                writeln!(
                    stdout.lock().unwrap(),
                    "{secs}.{nanos:09} Info Tick i={i} a={val_a} b={val_b} c={val_c}"
                )
                .unwrap();
                i += 1;
            },
        );
    }

    // Consumer side: decode and render rate, which bounds the sustainable log
    // rate and sizes the ring for a burst.
    {
        let records = 100_000;
        let (mut logger, mut consumer) = Logger::new(1 << 24);
        for i in 0..records {
            Payload::Ints.log(&mut logger, i, &input);
        }
        let mut out = String::with_capacity(1 << 24);
        let start = Instant::now();
        consumer.drain(&minstant::Anchor::new(), &mut out);
        let per = start.elapsed().as_nanos() as f64 / records as f64;
        let (rate, bytes) = (1000.0 / per, out.len() as u64 / records);
        println!(
            "\nconsumer render 4 ints: {per:.0} ns/record ({rate:.2} M/s), {bytes} chars/record"
        );
    }

    oc_log::assert_flush();
}

struct Bench {
    tsc: Tsc,
    samples: Vec<u64>,
    filter: Option<String>,
}

impl Bench {
    fn new(iters: usize, filter: Option<String>) -> Self {
        Self { tsc: Tsc::calibrate(), samples: Vec::with_capacity(iters), filter }
    }

    /// Times `iters` calls of `run`, calling `pause(n)` untimed before each,
    /// and reports per-call figures assuming `run` does `per` calls. Prints the
    /// percentiles and returns the allocations made on this thread.
    fn measure(
        &mut self,
        name: &str,
        iters: usize,
        per: usize,
        mut pause: impl FnMut(usize),
        mut run: impl FnMut(),
    ) -> usize {
        assert!(iters <= self.samples.capacity());
        if self
            .filter
            .as_deref()
            .is_some_and(|filter| !name.contains(filter))
        {
            return 0;
        }
        for n in 0..iters / 10 {
            pause(n);
            run();
        }

        self.samples.clear();
        let allocs = ALLOCS.get();
        for n in 0..iters {
            pause(n);
            let start = Tsc::now();
            run();
            self.samples.push(Tsc::now() - start);
        }
        let allocs = ALLOCS.get() - allocs;

        self.samples.sort_unstable();
        let pct = |quantile: f64| {
            self.tsc
                .ns(self.samples[((iters - 1) as f64 * quantile) as usize])
                / per as f64
        };
        let (p50, p99, p999, p9999, max) = (pct(0.5), pct(0.99), pct(0.999), pct(0.9999), pct(1.0));
        println!(
            "{name:<58} {p50:>8.1} {p99:>8.1} {p999:>8.1} {p9999:>8.1} {max:>10.1} {allocs:>7}"
        );

        allocs
    }
}

struct Tsc {
    ticks_per_ns: f64,
}

impl Tsc {
    fn calibrate() -> Self {
        let (ticks, start) = (Self::now(), Instant::now());
        std::thread::sleep(Duration::from_millis(200));
        let ticks = (Self::now() - ticks) as f64;

        Self { ticks_per_ns: ticks / start.elapsed().as_nanos() as f64 }
    }

    #[inline(always)]
    fn now() -> u64 {
        // SAFETY: Always available on x86_64.
        unsafe {
            // Fences the read from the code before it and the code after it.
            _mm_lfence();
            let tsc = _rdtsc();
            _mm_lfence();

            tsc
        }
    }

    fn ns(&self, ticks: u64) -> f64 {
        ticks as f64 / self.ticks_per_ns
    }
}

struct Input {
    val_a: u64,
    val_b: u64,
    val_c: u64,
    topic: &'static str,
    addr: SocketAddr,
    errno: Option<i32>,
}

#[derive(Clone, Copy)]
enum Payload {
    Empty,
    Ints,
    Str,
    Addr,
}

impl Payload {
    const ALL: [Self; 4] = [Self::Empty, Self::Ints, Self::Str, Self::Addr];

    const fn name(self) -> &'static str {
        match self {
            Self::Empty => "none",
            Self::Ints => "4 ints",
            Self::Str => "u64 + 32B str",
            Self::Addr => "u64 + addr + Option<i32>",
        }
    }

    #[inline(always)]
    fn log(self, logger: &mut Logger, i: u64, input: &Input) {
        match self {
            Self::Empty => oc_log::info!(logger: logger, "Tick"),
            Self::Ints => {
                oc_log::info!(logger: logger, %i, a = %input.val_a, b = %input.val_b, c = %input.val_c, "Tick");
            }
            Self::Str => oc_log::info!(logger: logger, %i, topic = input.topic, "Tick"),
            Self::Addr => {
                oc_log::info!(
                    logger: logger,
                    %i,
                    addr = %input.addr,
                    errno = ?input.errno,
                    "Client connected",
                );
            }
        }
    }
}

/// Drains to `/dev/null` on a pinned core until stopped.
struct Drainer {
    stop: Arc<AtomicBool>,
    handle: JoinHandle<()>,
}

/// What the drainer does when the ring is empty.
#[derive(Clone, Copy)]
enum Idle {
    Spin,
    Sleep(Duration),
}

impl Drainer {
    fn spawn(mut consumer: Consumer, core: usize, idle: Idle) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let handle = std::thread::spawn({
            let stop = stop.clone();
            move || {
                assert!(core_affinity::set_for_current(CoreId { id: core }));
                let mut devnull = File::create("/dev/null").unwrap();
                let mut out = String::with_capacity(1 << 20);
                while !stop.load(Ordering::Relaxed) {
                    consumer.drain(&minstant::Anchor::new(), &mut out);
                    if !out.is_empty() {
                        devnull.write_all(out.as_bytes()).unwrap();
                        out.clear();
                    } else if let Idle::Sleep(duration) = idle {
                        std::thread::sleep(duration);
                    }
                }
            }
        });

        Self { stop, handle }
    }

    fn stop(self) {
        self.stop.store(true, Ordering::Relaxed);
        self.handle.join().unwrap();
    }
}

/// Touches every cache line of a buffer larger than L2.
struct Thrash(Vec<u8>);

impl Thrash {
    fn run(&mut self) {
        for byte in self.0.iter_mut().step_by(64) {
            *byte = byte.wrapping_add(1);
        }
        black_box(&self.0);
    }
}

struct CountingAlloc;

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCS.set(ALLOCS.get() + 1);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOCS.set(ALLOCS.get() + 1);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}
