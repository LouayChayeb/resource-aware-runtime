//! Shows the three ways the pool protects itself from too much work.
//! Run with: cargo run --release --example admission

use std::hint::black_box;
use std::thread;
use std::time::{Duration, Instant};

use runtime::measure::stats::fmt_bytes;
use runtime::{PoolConfig, Requirements, SubmitError, WorkerPool};

const MIB: u64 = 1 << 20;

fn job_200ms() {
    thread::sleep(Duration::from_millis(200));
}

fn main() {
    backpressure();
    admission_control();
    memory_budget();
}

/// A full queue makes `submit` wait, which slows the producer down.
fn backpressure() {
    println!("1. Backpressure: 2 workers, queue of 2, 10 jobs of 200 ms");
    let mut pool = WorkerPool::with_config(PoolConfig {
        workers: 2,
        queue_capacity: 2,
        memory_budget: u64::MAX,
    });
    let start = Instant::now();
    for i in 0..10 {
        let before = Instant::now();
        pool.submit(format!("job-{i}"), job_200ms);
        println!(
            "   submit job-{i}: blocked {:>6.0?}, queue now {}",
            before.elapsed(),
            pool.queued()
        );
    }
    println!("   all submitted after {:.0?}", start.elapsed());
    pool.shutdown();
    println!();
}

/// A full queue makes `try_submit_with` refuse, so the caller can drop or retry.
fn admission_control() {
    println!("2. Admission control: same pool, but refuse instead of waiting");
    let mut pool = WorkerPool::with_config(PoolConfig {
        workers: 2,
        queue_capacity: 2,
        memory_budget: u64::MAX,
    });
    let (mut accepted, mut refused) = (0, 0);
    for i in 0..10 {
        match pool.try_submit_with(format!("job-{i}"), Requirements::default(), job_200ms) {
            Ok(_) => accepted += 1,
            Err(SubmitError::QueueFull) => refused += 1,
            Err(e) => panic!("unexpected: {e}"),
        }
    }
    println!("   accepted {accepted}, refused {refused} (at most 2 running + 2 queued)");
    pool.shutdown();
    println!();
}

/// Jobs only start when their memory reservation fits in the budget.
fn memory_budget() {
    let budget = 100 * MIB;
    println!(
        "3. Memory budget: 4 workers, budget {}, jobs reserve 40 MiB each",
        fmt_bytes(budget)
    );
    let mut pool = WorkerPool::with_config(PoolConfig {
        workers: 4,
        queue_capacity: 64,
        memory_budget: budget,
    });

    match pool.submit_with("huge", Requirements::reserve(200 * MIB), || {}) {
        Err(e) => println!("   huge job refused: {e}"),
        Ok(_) => println!("   huge job accepted?!"),
    }

    let start = Instant::now();
    for i in 0..6 {
        pool.submit_with(format!("job-{i}"), Requirements::reserve(40 * MIB), || {
            let buffer = vec![1u8; 30 << 20];
            black_box(&buffer);
            thread::sleep(Duration::from_millis(200));
        })
        .unwrap();
    }
    pool.submit_with("liar", Requirements::reserve(10 * MIB), || {
        black_box(vec![1u8; 30 << 20]);
    })
    .unwrap();

    let reports = pool.shutdown();
    println!("   finished in {:.0?}", start.elapsed());
    for r in &reports {
        println!(
            "   {:<6} started after {:>6.0?}  reserved {:>9}  peak {:>9}{}",
            r.name,
            r.waited,
            fmt_bytes(r.requirements.memory),
            fmt_bytes(r.usage.peak),
            if r.exceeded_reservation() {
                "  <- used more than it reserved"
            } else {
                ""
            }
        );
    }
}
