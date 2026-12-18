//! Benchmark for [`oc_queue::broadcast_fixed`]. x86-64 Linux only.
//!
//! ```text
//! cargo run --release --example queue_bench -- <producer cpu> <consumer cpu>
//! ```
//!
//! Use two physical cores that share an L3 cache, not two threads of one core.
//!
//! For 64, 128 and 256 byte messages it reports:
//!
//! - One-thread throughput: mean cost of `write`, of a message in a batch of 16
//!   (`stage`, then one `commit`), of `try_read`, and of `try_drain_synced` in
//!   groups of 16 after a single `sync` per block.
//! - Two-thread throughput: the producer sends with no gap, by `write` or in
//!   batches of 16, while the consumer reads. Mean cost of a message for the
//!   producer, run time for each message the consumer received, and the share
//!   of the messages it lost to `Lag`.
//! - Sparse latency: one message each 20 us across two threads.
//! - Burst latency: 16 messages back to back each 100 us, one `write` each.
//! - Batch latency: 16 messages each 100 us, staged, then committed in one
//!   step.
//!
//! Latency is the consumer timestamp after `try_read` minus the producer
//! timestamp before `write`. For a batch, it is the timestamp after the
//! `try_read` of its first message minus the timestamp before its first
//! `stage`. The write cost includes one `rdtscp`. The write cost in a batch is
//! the cost of the batch, with its `commit` and one `rdtscp`, divided by 16.

#![expect(clippy::print_stdout, reason = "the report goes to stdout")]

use std::hint::black_box;
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use oc_queue::broadcast_fixed::{self, ReadError};

/// Slots in the queue under test.
const CAPACITY: usize = 1024;
/// Messages in one block of the throughput tests.
const BLOCK: usize = CAPACITY / 2;
/// Messages in one burst or batch.
const GROUP: usize = 16;
const ROUNDS: usize = 5;
/// Throughput rows, in the order of [`Results::throughput`].
const THROUGHPUT: [&str; 10] = [
    "one-thread write",
    "one-thread batch16",
    "one-thread read",
    "one-thread drain16",
    "two-thread write",
    "  received",
    "  lost %",
    "two-thread batch16",
    "  received",
    "  lost %",
];
/// Latency tests, in the order of [`Results::samples`].
const TESTS: [&str; 6] = [
    "sparse latency",
    "sparse write",
    "burst16 latency",
    "burst16 write",
    "batch16 latency",
    "batch16 write",
];

fn main() {
    let cpus: Vec<usize> = std::env::args()
        .skip(1)
        .map(|arg| arg.parse().unwrap())
        .collect();
    let [producer_cpu, consumer_cpu] = cpus[..] else {
        panic!("usage: queue_bench <producer cpu> <consumer cpu>");
    };

    // A bad consumer CPU must fail here, not in the consumer thread.
    pin(consumer_cpu);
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
    let sizes = || {
        print!("{:<18}", "");
        for result in &results {
            print!("{:>8}B", result.bytes);
        }
        println!();
    };

    println!("\nThroughput: mean ns for each message sent, or received, with no gap");
    sizes();
    for (row, name) in THROUGHPUT.into_iter().enumerate() {
        print!("{name:<18}");
        for result in &results {
            print!("{:>9.2}", result.throughput[row]);
        }
        println!();
    }

    println!("\nLatency: mean ns of the fastest 90% of the samples");
    sizes();
    for (row, name) in TESTS.into_iter().enumerate() {
        print!("{name:<18}");
        for result in &results {
            let kept = &result.samples[row][..result.samples[row].len() * 9 / 10];
            print!("{:>9.2}", kept.iter().sum::<u64>() as f64 / kept.len() as f64 / ticks_per_ns);
        }
        println!();
    }

    println!("\nLatency: percentiles, ns");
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

    let mut throughput = [0.0; 10];
    let mut samples = [const { Vec::new() }; 6];
    for _ in 0..ROUNDS {
        let (write, read) = one_thread::<N>(4000, Mode::Write);
        let (batch, drain) = one_thread::<N>(4000, Mode::Batch);
        let (write_send, write_recv, write_lost) =
            two_thread_no_gap::<N>(consumer_cpu, 4000, Mode::Write);
        let (batch_send, batch_recv, batch_lost) =
            two_thread_no_gap::<N>(consumer_cpu, 4000, Mode::Batch);
        let round = [
            write / ticks_per_ns,
            batch / ticks_per_ns,
            read / ticks_per_ns,
            drain / ticks_per_ns,
            write_send / ticks_per_ns,
            write_recv / ticks_per_ns,
            write_lost,
            batch_send / ticks_per_ns,
            batch_recv / ticks_per_ns,
            batch_lost,
        ];
        for (mean, value) in throughput.iter_mut().zip(round) {
            *mean += value / ROUNDS as f64;
        }

        let tests = [
            (20_000, 1, gap_sparse, Mode::Write),
            (2_000, GROUP, gap_burst, Mode::Write),
            (2_000, GROUP, gap_burst, Mode::Batch),
        ];
        for (test, (groups, burst, gap, mode)) in tests.into_iter().enumerate() {
            let (latency, cost) = two_thread::<N>(consumer_cpu, groups, burst, gap, mode);
            samples[2 * test].extend(latency);
            samples[2 * test + 1].extend(cost);
        }
    }
    for test in &mut samples {
        test.sort_unstable();
    }

    Results { bytes: size_of::<Msg<N>>(), throughput, samples }
}

/// Results for one message size.
struct Results {
    bytes: usize,
    /// Mean of each throughput row: ns, or percent for the lost rows.
    throughput: [f64; 10],
    /// Sorted samples of each latency test, in ticks.
    samples: [Vec<u64>; 6],
}

/// How the producer sends a group of messages.
#[derive(Clone, Copy)]
enum Mode {
    /// One `write` for each message.
    Write,
    /// One `stage` for each message, then one `commit`.
    Batch,
}

/// Times blocks of sends, then blocks of reads, on one thread. Returns ticks
/// per message sent and ticks per read.
fn one_thread<const N: usize>(blocks: usize, mode: Mode) -> (f64, f64) {
    let (mut producer, mut consumer) = broadcast_fixed::new::<Msg<N>>(CAPACITY);
    let source = block::<N>();

    let (mut send_ticks, mut read_ticks) = (0, 0);
    for block in 0..blocks + 4 {
        let start = now();
        send(&mut producer, &source, mode);
        let mid = now();
        match mode {
            Mode::Write => {
                for msg in &source {
                    let got = consumer.try_read().unwrap();
                    assert_eq!(black_box(&got).seq, msg.seq);
                }
            }
            Mode::Batch => {
                let mut out = [MaybeUninit::uninit(); GROUP];
                consumer.sync();
                for group in source.chunks(GROUP) {
                    let got = consumer.try_drain_synced(&mut out).unwrap();
                    assert_eq!(got.len(), group.len());
                    for (got, msg) in black_box(got).iter().zip(group) {
                        assert_eq!(got.seq, msg.seq);
                    }
                }
            }
        }
        let end = now();

        // The first 4 blocks touch the pages and warm the caches.
        if block >= 4 {
            send_ticks += mid - start;
            read_ticks += end - mid;
        }
    }

    let ops = (blocks * BLOCK) as f64;

    (send_ticks as f64 / ops, read_ticks as f64 / ops)
}

/// Sends `blocks` blocks with no gap while the consumer reads. Returns the
/// producer ticks per message, the run ticks per message that the consumer
/// received, and the percent of the messages that it lost.
fn two_thread_no_gap<const N: usize>(
    consumer_cpu: usize,
    blocks: usize,
    mode: Mode,
) -> (f64, f64, f64) {
    let (mut producer, consumer) = queue::<N>();
    let source = block::<N>();
    let total = (blocks * BLOCK) as u64;
    let ready = AtomicBool::new(false);

    std::thread::scope(|scope| {
        // Move the consumer handle so it lives on the consumer's stack.
        let ready = &ready;
        let receiver = scope.spawn(move || {
            let mut consumer = consumer;
            pin(consumer_cpu);
            ready.store(true, Ordering::Release);

            let (mut received, mut lost) = (0u64, 0u64);
            loop {
                match consumer.try_read() {
                    Ok(msg) => {
                        // A wrong lag count breaks this order.
                        assert_eq!(black_box(&msg).seq, (received + lost) % BLOCK as u64);
                        received += 1;
                    }
                    Err(ReadError::Empty) => {}
                    Err(ReadError::Lag(missed)) => lost += missed,
                    Err(ReadError::Closed) => break,
                }
            }

            (received, lost)
        });

        while !ready.load(Ordering::Acquire) {}

        let start = now();
        for _ in 0..blocks {
            send(&mut producer, &source, mode);
        }
        let ticks = (now() - start) as f64;

        // The consumer reads what is left, then stops.
        drop(producer);
        let (received, lost) = receiver.join().unwrap();
        assert_eq!(received + lost, total);

        (ticks / total as f64, ticks / received as f64, 100.0 * lost as f64 / total as f64)
    })
}

/// Sends `groups` bursts of `burst` messages with `gap` ticks between bursts.
/// Returns the one-way latency and the write cost of each message, or of each
/// batch, in ticks.
fn two_thread<const N: usize>(
    consumer_cpu: usize,
    groups: usize,
    burst: usize,
    gap: u64,
    mode: Mode,
) -> (Vec<u64>, Vec<u64>) {
    let (mut producer, consumer) = queue::<N>();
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
            match mode {
                Mode::Write => {
                    for msg in staged {
                        let start = now();
                        producer.write(msg);
                        let end = now();
                        sent.push(start);
                        cost.push(end - start);
                    }
                }
                Mode::Batch => {
                    // A timestamp between two stages would slow the batch.
                    let start = now();
                    for msg in staged {
                        producer.stage(msg);
                    }
                    producer.commit();
                    let end = now();
                    sent.push(start);
                    // The share of one message, to the nearest tick.
                    cost.push((end - start + burst as u64 / 2) / burst as u64);
                }
            }
            next += gap;
        }

        // A batch has one send timestamp: pair it with its first message.
        let step = match mode {
            Mode::Write => 1,
            Mode::Batch => burst,
        };
        let latency = receiver
            .join()
            .unwrap()
            .iter()
            .step_by(step)
            .zip(&sent)
            .map(|(recv, send)| recv - send)
            .collect();

        (latency, cost)
    })
}

/// Returns a queue with all its pages touched and no unread message.
fn queue<const N: usize>() -> (broadcast_fixed::Producer<Msg<N>>, broadcast_fixed::Consumer<Msg<N>>)
{
    let (mut producer, mut consumer) = broadcast_fixed::new::<Msg<N>>(CAPACITY);
    for seq in 0..2 * CAPACITY as u64 {
        producer.write(&Msg { seq, body: [seq; N] });
        consumer.try_read().unwrap();
    }

    (producer, consumer)
}

/// Returns one block of messages; each `seq` is the position in the block.
fn block<const N: usize>() -> Vec<Msg<N>> {
    let block = (0..BLOCK as u64)
        .map(|seq| Msg { seq, body: [seq; N] })
        .collect();

    black_box(block)
}

/// Sends one block of messages.
fn send<const N: usize>(
    producer: &mut broadcast_fixed::Producer<Msg<N>>,
    block: &[Msg<N>],
    mode: Mode,
) {
    match mode {
        Mode::Write => {
            for msg in block {
                producer.write(msg);
            }
        }
        Mode::Batch => {
            for batch in block.as_chunks::<GROUP>().0 {
                for msg in batch {
                    producer.stage(msg);
                }
                producer.commit();
            }
        }
    }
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
