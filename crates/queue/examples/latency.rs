//! Latency harness for [`oc_queue::broadcast_fixed`]. x86-64 Linux only.
//!
//! ```text
//! cargo run --release --example latency -- <producer cpu> <consumer cpu>
//! ```
//!
//! Use two physical cores that share an L3 cache, not two threads of one core.
//!
//! For 64, 128 and 256 byte messages it reports:
//!
//! - One thread: mean cost of `write` and of `try_read`.
//! - Sparse: one message each 20 us across two threads.
//! - Burst: 16 messages back to back each 100 us across two threads.
//!
//! Latency is the consumer timestamp after `try_read` minus the producer
//! timestamp before `write`. The `write` cost includes one `rdtscp`.

#![expect(clippy::print_stdout, reason = "the report goes to stdout")]

use std::hint::black_box;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use oc_queue::broadcast_fixed::{self, ReadError};

/// Slots in the queue under test.
const CAPACITY: usize = 1024;
/// Messages in one block of the one-thread test.
const BLOCK: usize = CAPACITY / 2;
const ROUNDS: usize = 5;
/// Two-thread tests, in the order of [`Results::samples`].
const TESTS: [&str; 4] = ["sparse latency", "sparse write", "burst16 latency", "burst16 write"];

fn main() {
    let cpus: Vec<usize> = std::env::args()
        .skip(1)
        .map(|arg| arg.parse().unwrap())
        .collect();
    let [producer_cpu, consumer_cpu] = cpus[..] else {
        panic!("usage: latency <producer cpu> <consumer cpu>");
    };

    pin(producer_cpu);
    let ticks_per_ns = ticks_per_ns();
    println!(
        "capacity {CAPACITY}; producer cpu {producer_cpu}; consumer cpu {consumer_cpu}; {ROUNDS} \
         rounds; {ticks_per_ns:.4} tsc ticks/ns"
    );

    let results = [
        measure::<7>(consumer_cpu, ticks_per_ns),
        measure::<15>(consumer_cpu, ticks_per_ns),
        measure::<31>(consumer_cpu, ticks_per_ns),
    ];

    println!("\nMean, ns (two-thread rows use the fastest 90% of the samples)");
    print!("{:<18}", "");
    for result in &results {
        print!("{:>8}B", result.bytes);
    }
    println!();
    for (row, name) in ["one-thread write", "one-thread read"]
        .into_iter()
        .enumerate()
    {
        print!("{name:<18}");
        for result in &results {
            print!("{:>9.2}", result.one_thread[row] / ticks_per_ns);
        }
        println!();
    }
    for (row, name) in TESTS.into_iter().enumerate() {
        print!("{name:<18}");
        for result in &results {
            let kept = &result.samples[row][..result.samples[row].len() * 9 / 10];
            print!("{:>9.2}", kept.iter().sum::<u64>() as f64 / kept.len() as f64 / ticks_per_ns);
        }
        println!();
    }

    println!("\nPercentiles, ns");
    println!("{:<18}{:>9}{:>9}{:>9}{:>9}{:>9}", "", "size", "p50", "p90", "p99", "p99.9");
    for (row, name) in TESTS.into_iter().enumerate() {
        for (index, result) in results.iter().enumerate() {
            let samples = &result.samples[row];
            let ns = |pct: f64| {
                samples[((samples.len() - 1) as f64 * pct) as usize] as f64 / ticks_per_ns
            };
            println!(
                "{:<18}{:>8}B{:>9.0}{:>9.0}{:>9.0}{:>9.0}",
                if index == 0 { name } else { "" },
                result.bytes,
                ns(0.5),
                ns(0.9),
                ns(0.99),
                ns(0.999),
            );
        }
    }
}

/// Runs all tests for one message size.
fn measure<const N: usize>(consumer_cpu: usize, ticks_per_ns: f64) -> Results {
    let gap_sparse = (20_000.0 * ticks_per_ns) as u64;
    let gap_burst = (100_000.0 * ticks_per_ns) as u64;

    let mut means = [0.0; 2];
    let mut samples = [const { Vec::new() }; 4];
    for _ in 0..ROUNDS {
        let (write, read) = one_thread::<N>(4000);
        means[0] += write / ROUNDS as f64;
        means[1] += read / ROUNDS as f64;

        let (latency, cost) = two_thread::<N>(consumer_cpu, 20_000, 1, gap_sparse);
        samples[0].extend(latency);
        samples[1].extend(cost);

        let (latency, cost) = two_thread::<N>(consumer_cpu, 2_000, 16, gap_burst);
        samples[2].extend(latency);
        samples[3].extend(cost);
    }
    for test in &mut samples {
        test.sort_unstable();
    }

    Results { bytes: size_of::<Msg<N>>(), one_thread: means, samples }
}

/// Results for one message size, in ticks.
struct Results {
    bytes: usize,
    /// Mean cost of `write` and of `try_read` on one thread.
    one_thread: [f64; 2],
    /// Sorted samples of each two-thread test.
    samples: [Vec<u64>; 4],
}

/// Times blocks of writes, then blocks of reads, on one thread. Returns ticks
/// per write and ticks per read.
fn one_thread<const N: usize>(blocks: usize) -> (f64, f64) {
    let (mut producer, mut consumer) = broadcast_fixed::new::<Msg<N>>(CAPACITY);
    let source: Vec<Msg<N>> = (0..BLOCK as u64)
        .map(|seq| Msg { seq, body: [seq; N] })
        .collect();
    let source = black_box(source);

    let (mut write_ticks, mut read_ticks) = (0, 0);
    for block in 0..blocks + 4 {
        let start = now();
        for msg in &source {
            producer.write(msg);
        }
        let mid = now();
        for msg in &source {
            let got = consumer.try_read().unwrap();
            assert_eq!(black_box(&got).seq, msg.seq);
        }
        let end = now();

        // The first 4 blocks touch the pages and warm the caches.
        if block >= 4 {
            write_ticks += mid - start;
            read_ticks += end - mid;
        }
    }

    let ops = (blocks * BLOCK) as f64;

    (write_ticks as f64 / ops, read_ticks as f64 / ops)
}

/// Sends `groups` bursts of `burst` messages with `gap` ticks between bursts.
/// Returns the one-way latency and the write cost of each message in ticks.
fn two_thread<const N: usize>(
    consumer_cpu: usize,
    groups: usize,
    burst: usize,
    gap: u64,
) -> (Vec<u64>, Vec<u64>) {
    let (mut producer, mut consumer) = broadcast_fixed::new::<Msg<N>>(CAPACITY);

    // Touch all pages.
    for seq in 0..2 * CAPACITY as u64 {
        producer.write(&Msg { seq, body: [seq; N] });
        consumer.try_read().unwrap();
    }

    let total = groups * burst;
    let ready = AtomicBool::new(false);

    std::thread::scope(|scope| {
        // Move the consumer handle so it lives on the consumer's stack.
        let ready = &ready;
        let receiver = scope.spawn(move || {
            let mut consumer = consumer;
            pin(consumer_cpu);
            let mut received = Vec::with_capacity(total);
            ready.store(true, Ordering::Release);

            while received.len() < total {
                match consumer.try_read() {
                    Ok(msg) => {
                        let stamp = now();
                        let expect = received.len() as u64;
                        assert_eq!(msg.seq, expect);
                        assert!(msg.body.iter().all(|word| *word == expect), "torn read");
                        received.push(stamp);
                    }
                    Err(ReadError::Empty) => {}
                    Err(ReadError::Lag(_)) => panic!("consumer lagged; the host stalled it"),
                    Err(ReadError::Closed) => unreachable!(),
                }
            }

            received
        });

        while !ready.load(Ordering::Acquire) {}

        let mut sent = Vec::with_capacity(total);
        let mut cost = Vec::with_capacity(total);
        let mut staged = vec![Msg { seq: 0, body: [0; N] }; burst];
        let mut seq = 0;
        let mut next = now() + gap;
        for _ in 0..groups {
            // Build the burst before the wait so the copy reads settled memory.
            for msg in &mut staged {
                *msg = Msg { seq, body: [seq; N] };
                seq += 1;
            }
            let staged = black_box(&staged);

            while now() < next {}
            for msg in staged {
                let start = now();
                producer.write(msg);
                let end = now();
                sent.push(start);
                cost.push(end - start);
            }
            next += gap;
        }

        let latency = receiver
            .join()
            .unwrap()
            .iter()
            .zip(&sent)
            .map(|(recv, send)| recv - send)
            .collect();

        (latency, cost)
    })
}

#[derive(Clone, Copy)]
#[repr(C)]
struct Msg<const N: usize> {
    seq: u64,
    body: [u64; N],
}

/// Measures the timestamp counter rate against the monotonic clock.
fn ticks_per_ns() -> f64 {
    let start = Instant::now();
    let tsc = now();
    while start.elapsed() < Duration::from_millis(300) {}

    (now() - tsc) as f64 / start.elapsed().as_nanos() as f64
}

/// Pins the calling thread to `cpu`.
#[cfg(target_os = "linux")]
fn pin(cpu: usize) {
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut set);
        assert_eq!(libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &raw const set), 0);
    }
}

#[cfg(not(target_os = "linux"))]
fn pin(_cpu: usize) {
    panic!("Linux only");
}

/// Reads the timestamp counter.
#[cfg(target_arch = "x86_64")]
#[inline(always)]
fn now() -> u64 {
    let mut aux = 0;
    unsafe { std::arch::x86_64::__rdtscp(&raw mut aux) }
}

#[cfg(not(target_arch = "x86_64"))]
fn now() -> u64 {
    panic!("x86-64 only");
}
