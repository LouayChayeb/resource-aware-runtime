//! Each thread increments only its own counter, so no data is shared, yet
//! counters packed next to each other are much slower than counters padded
//! onto separate cache lines.
//!
//! Run with: cargo bench --bench false_sharing

use std::sync::Barrier;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use runtime::CachePadded;

const INCREMENTS: u64 = 20_000_000;
const RUNS: usize = 3;

/// Every thread adds 1 to its own counter `INCREMENTS` times.
fn run<C: Sync>(counters: &[C], get: fn(&C) -> &AtomicU64) -> Duration {
    let start = Barrier::new(counters.len() + 1);
    let started = thread::scope(|s| {
        for counter in counters {
            let start = &start;
            s.spawn(move || {
                start.wait();
                let c = get(counter);
                for _ in 0..INCREMENTS {
                    c.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        start.wait();
        Instant::now()
    });
    started.elapsed()
}

fn median(mut samples: Vec<Duration>) -> Duration {
    samples.sort();
    samples[samples.len() / 2]
}

fn main() {
    let cores = thread::available_parallelism().map_or(4, |n| n.get());
    println!(
        "{INCREMENTS} increments per thread, each thread on its own counter (median of {RUNS} runs)\n"
    );
    println!(
        "{:>7} | {:>16} | {:>16} | {:>8}",
        "threads", "packed (8 bytes)", "padded (64 B)", "slowdown"
    );
    for threads in [1, 2, 4, 8].into_iter().filter(|&t| t <= cores) {
        let packed: Vec<AtomicU64> = (0..threads).map(|_| AtomicU64::new(0)).collect();
        let padded: Vec<CachePadded<AtomicU64>> = (0..threads)
            .map(|_| CachePadded(AtomicU64::new(0)))
            .collect();

        let packed_time = median((0..RUNS).map(|_| run(&packed, |c| c)).collect());
        let padded_time = median((0..RUNS).map(|_| run(&padded, |c| &c.0)).collect());
        println!(
            "{:>7} | {:>16.0?} | {:>16.0?} | {:>7.1}x",
            threads,
            packed_time,
            padded_time,
            packed_time.as_secs_f64() / padded_time.as_secs_f64()
        );
    }
}
