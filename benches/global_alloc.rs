//! An allocation-heavy workload run through the worker pool. Run it twice and
//! compare, because the global allocator is chosen at compile time:
//!
//!   cargo bench --bench global_alloc                                  # glibc
//!   cargo bench --bench global_alloc --features thread-cache-alloc    # ours

use std::collections::HashMap;
use std::hint::black_box;
use std::time::{Duration, Instant};

use runtime::memory::trace::SplitMix64;
use runtime::{GLOBAL_ALLOCATOR, WorkerPool};

const JOBS: usize = 400;
const RUNS: usize = 5;

/// Typical small-object churn: strings, a vector of them, a hash map,
/// sorting, then everything freed.
fn job(seed: u64) {
    let mut rng = SplitMix64::new(seed);
    let words: Vec<String> = (0..2_000)
        .map(|_| {
            let len = 3 + rng.below(20) as usize;
            (0..len)
                .map(|_| (b'a' + rng.below(26) as u8) as char)
                .collect()
        })
        .collect();
    let mut counts: HashMap<&str, usize> = HashMap::new();
    for w in &words {
        *counts.entry(&w[..2]).or_default() += 1;
    }
    let mut sorted: Vec<&String> = words.iter().collect();
    sorted.sort();
    let joined: Vec<String> = sorted
        .chunks(8)
        .map(|c| c.iter().map(|s| s.as_str()).collect())
        .collect();
    black_box((counts.len(), joined.len()));
}

fn run(workers: usize) -> Duration {
    let mut pool = WorkerPool::new(workers);
    let start = Instant::now();
    for i in 0..JOBS {
        pool.submit("churn", move || job(i as u64));
    }
    pool.shutdown();
    start.elapsed()
}

fn main() {
    println!("global allocator: {GLOBAL_ALLOCATOR}");
    println!("{JOBS} jobs, each ~6,000 small allocations (median of {RUNS} runs)\n");
    println!("{:>7} | {:>10} | {:>12}", "workers", "time", "jobs/second");
    let cores = std::thread::available_parallelism().map_or(4, |n| n.get());
    for workers in [1, 2, 4, 8].into_iter().filter(|&w| w <= cores) {
        run(workers); // warm-up
        let mut times: Vec<Duration> = (0..RUNS).map(|_| run(workers)).collect();
        times.sort();
        let t = times[RUNS / 2];
        println!(
            "{:>7} | {:>10.1?} | {:>12.0}",
            workers,
            t,
            JOBS as f64 / t.as_secs_f64()
        );
    }
}
