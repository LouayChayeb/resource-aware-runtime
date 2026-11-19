//! Runs the same jobs with different worker counts to show where adding
//! workers stops helping. Run with: cargo run --release --bin scaling

use std::hint::black_box;
use std::thread;
use std::time::{Duration, Instant};

use runtime::WorkerPool;

const JOBS: usize = 48;

/// Keeps one core busy computing.
fn cpu_bound() {
    let mut x: u64 = 1;
    for i in 0..20_000_000u64 {
        x = black_box(x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(i));
    }
    black_box(x);
}

/// Waits without using a core, like a job waiting on disk or network.
fn io_bound() {
    thread::sleep(Duration::from_millis(20));
}

fn run(workers: usize, work: fn()) -> Duration {
    let mut pool = WorkerPool::new(workers);
    let start = Instant::now();
    for i in 0..JOBS {
        pool.submit(format!("job-{i}"), work);
    }
    pool.shutdown();
    start.elapsed()
}

fn main() {
    let cores = thread::available_parallelism().map_or(4, |n| n.get());
    let mut counts = vec![1, 2, 4, cores, cores * 2, cores * 4];
    counts.sort_unstable();
    counts.dedup();

    // Warm-up so the first measured run isn't paying for cold caches.
    run(cores, cpu_bound);

    println!("{JOBS} jobs per run, {cores} logical cores\n");
    println!(
        "{:>7} | {:>10} {:>8} | {:>10} {:>8}",
        "workers", "cpu-bound", "speedup", "io-bound", "speedup"
    );

    let cpu_base = run(1, cpu_bound);
    let io_base = run(1, io_bound);
    for &workers in &counts {
        let (cpu, io) = if workers == 1 {
            (cpu_base, io_base)
        } else {
            (run(workers, cpu_bound), run(workers, io_bound))
        };
        println!(
            "{:>7} | {:>10.0?} {:>7.1}x | {:>10.0?} {:>7.1}x",
            workers,
            cpu,
            cpu_base.as_secs_f64() / cpu.as_secs_f64(),
            io,
            io_base.as_secs_f64() / io.as_secs_f64(),
        );
    }
}
