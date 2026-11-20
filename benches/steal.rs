//! Fork-join workloads on a central queue vs. work stealing.
//!
//! Run with: cargo bench --bench steal

use std::hint::black_box;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use runtime::exec::steal::spawn;
use runtime::{Mode, StealPool, StealStats};

const RUNS: usize = 5;

/// Sums `data[lo..hi]` by splitting it in half until chunks are small.
fn sum(data: Arc<Vec<u64>>, lo: usize, hi: usize, total: Arc<AtomicU64>) {
    if hi - lo <= 4096 {
        let s: u64 = data[lo..hi].iter().sum();
        total.fetch_add(s, Ordering::Relaxed);
        return;
    }
    let mid = (lo + hi) / 2;
    let (d, t) = (Arc::clone(&data), Arc::clone(&total));
    spawn(move || sum(d, lo, mid, t));
    spawn(move || sum(data, mid, hi, total));
}

/// A tree of tasks that do nothing: pure scheduling overhead.
fn tree(depth: u32) {
    if depth > 0 {
        spawn(move || tree(depth - 1));
        spawn(move || tree(depth - 1));
    } else {
        black_box(depth);
    }
}

fn time(workers: usize, mode: Mode, start: impl Fn(&StealPool)) -> (Duration, StealStats) {
    let mut samples = Vec::new();
    let mut stats = StealStats::default();
    for _ in 0..RUNS {
        let pool = StealPool::new(workers, mode);
        let t = Instant::now();
        start(&pool);
        pool.wait();
        samples.push(t.elapsed());
        stats = pool.stats();
    }
    samples.sort();
    (samples[RUNS / 2], stats)
}

fn main() {
    let data: Arc<Vec<u64>> = Arc::new((0..16_000_000u64).collect());
    let expected: u64 = data.iter().sum();
    let cores = std::thread::available_parallelism().map_or(4, |n| n.get());

    for (title, workload) in [
        ("parallel sum of 16M numbers (8,191 tasks)", 0),
        ("tree of 262,143 empty tasks", 1),
    ] {
        println!("{title}, median of {RUNS} runs\n");
        println!(
            "{:>7} | {:>10} | {:>10} | {:>7} | {:>9}",
            "workers", "central", "stealing", "speedup", "stolen"
        );
        for workers in [1, 2, 4, 8].into_iter().filter(|&w| w <= cores) {
            let run = |mode| {
                time(workers, mode, |pool| {
                    if workload == 0 {
                        let total = Arc::new(AtomicU64::new(0));
                        let (d, t) = (Arc::clone(&data), Arc::clone(&total));
                        let n = data.len();
                        pool.spawn(move || sum(d, 0, n, t));
                        pool.wait();
                        assert_eq!(total.load(Ordering::Relaxed), expected);
                    } else {
                        pool.spawn(|| tree(17));
                    }
                })
            };
            let (central, _) = run(Mode::Central);
            let (stealing, stats) = run(Mode::Stealing);
            println!(
                "{:>7} | {:>10.1?} | {:>10.1?} | {:>6.1}x | {:>8.2}%",
                workers,
                central,
                stealing,
                central.as_secs_f64() / stealing.as_secs_f64(),
                100.0 * stats.stolen as f64 / (stats.local + stats.stolen) as f64
            );
        }
        println!();
    }
}
