use std::hint::black_box;
use std::thread;
use std::time::{Duration, Instant};

use runtime::measure::stats::fmt_bytes;
use runtime::{Outcome, Summary, WorkerPool};

const WORKERS: usize = 4;

/// Waits 300 ms without using the CPU.
fn sleep_job() {
    thread::sleep(Duration::from_millis(300));
}

/// Keeps a core busy for a while.
fn compute_job() {
    let mut x: u64 = 1;
    for i in 0..100_000_000u64 {
        x = black_box(x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(i));
    }
    black_box(x);
}

/// Builds a 40 MiB buffer, uses it, frees it.
fn memory_job() {
    let buffer = vec![1u8; 40 << 20];
    black_box(buffer.iter().map(|&b| b as u64).sum::<u64>());
}

/// Allocates 4 MiB and never frees it.
fn leaky_job() {
    // `black_box` stops the optimiser from deleting an allocation nobody reads.
    let buffer: Vec<u8> = black_box(vec![0; 4 << 20]);
    std::mem::forget(buffer);
}

fn main() {
    let mut pool = WorkerPool::new(WORKERS);
    let start = Instant::now();

    for i in 0..3 {
        pool.submit(format!("sleep-{i}"), sleep_job);
        pool.submit(format!("compute-{i}"), compute_job);
        pool.submit(format!("memory-{i}"), memory_job);
    }
    pool.submit("leaky", leaky_job);
    pool.submit("crash", || panic!("this job fails on purpose"));

    let reports = pool.shutdown();
    let total = start.elapsed();

    println!();
    println!(
        "{:<4} {:<10} {:>6} {:>9} {:>9} {:>9} {:>10} {:>10} {:>10}  outcome",
        "id", "name", "worker", "waited", "ran", "cpu", "allocated", "peak", "retained"
    );
    for r in &reports {
        let outcome = match &r.outcome {
            Outcome::Completed => "ok".to_string(),
            Outcome::Panicked(msg) => format!("panicked: {msg}"),
            Outcome::Failed(msg) => format!("failed: {msg}"),
            Outcome::Cancelled => "cancelled".to_string(),
        };
        let u = &r.usage;
        println!(
            "{:<4} {:<10} {:>6} {:>9.0?} {:>9.0?} {:>9.0?} {:>10} {:>10} {:>10}  {outcome}",
            r.id,
            r.name,
            r.worker,
            r.waited,
            r.ran,
            u.cpu,
            fmt_bytes(u.allocated),
            fmt_bytes(u.peak),
            fmt_bytes(u.retained.max(0) as u64),
        );
    }

    println!();
    println!("{WORKERS} workers");
    print!("{}", Summary::new(&reports, total));
}
