//! Runs one mixed workload under each scheduling policy and compares how long
//! each kind of job waited. Run with: cargo run --release --example scheduling

use std::thread;
use std::time::{Duration, Instant};

use runtime::{
    Fifo, JobReport, Percentiles, PoolConfig, Priority, PriorityAging, Requirements, Scheduler,
    SkipAhead, WorkerPool,
};

const MIB: u64 = 1 << 20;

/// 40 jobs: every 5th is big (70 MiB, 200 ms), the rest are small (5 MiB,
/// 20 ms) and alternate between high and low priority. Only one big job fits
/// in the 100 MiB budget at a time.
fn workload() -> Vec<(String, Requirements, Duration)> {
    (0..40)
        .map(|i| {
            if i % 5 == 0 {
                (
                    format!("big-{i}"),
                    Requirements::reserve(70 * MIB),
                    Duration::from_millis(200),
                )
            } else {
                let priority = if i % 2 == 0 {
                    Priority::High
                } else {
                    Priority::Low
                };
                let kind = if priority == Priority::High {
                    "high"
                } else {
                    "low"
                };
                (
                    format!("{kind}-{i}"),
                    Requirements::reserve(5 * MIB).with_priority(priority),
                    Duration::from_millis(20),
                )
            }
        })
        .collect()
}

fn run(scheduler: Box<dyn Scheduler>) -> (Duration, Vec<JobReport>) {
    let mut pool = WorkerPool::with_scheduler(
        PoolConfig {
            workers: 4,
            queue_capacity: 64,
            memory_budget: 100 * MIB,
        },
        scheduler,
    );
    let start = Instant::now();
    for (name, requirements, duration) in workload() {
        pool.submit_with(name, requirements, move || thread::sleep(duration))
            .unwrap();
    }
    let reports = pool.shutdown();
    (start.elapsed(), reports)
}

fn waited(reports: &[JobReport], prefix: &str) -> Percentiles {
    Percentiles::of(
        reports
            .iter()
            .filter(|r| r.name.starts_with(prefix))
            .map(|r| r.waited)
            .collect(),
    )
    .unwrap()
}

/// Whole milliseconds, so seconds don't get rounded away (1.6 s, not "2s").
fn ms(d: Duration) -> String {
    format!("{} ms", d.as_millis())
}

fn main() {
    println!("40 jobs, 4 workers, 100 MiB budget: 8 big (70 MiB, 200 ms), 32 small (5 MiB, 20 ms)");
    println!("time each job waited before starting:\n");
    println!(
        "{:<16} {:>8} | {:>17} | {:>17} | {:>17}",
        "policy", "total", "big p50 / max", "high p50 / max", "low p50 / max"
    );

    let policies: Vec<Box<dyn Scheduler>> = vec![
        Box::new(Fifo::default()),
        Box::new(SkipAhead::new(8)),
        Box::new(PriorityAging::new(Duration::from_millis(500), 8)),
    ];
    for scheduler in policies {
        let name = scheduler.name();
        let (total, reports) = run(scheduler);
        let cell = |prefix| {
            let p = waited(&reports, prefix);
            format!("{:>7} / {:>7}", ms(p.p50), ms(p.max))
        };
        println!(
            "{:<16} {:>8} | {} | {} | {}",
            name,
            ms(total),
            cell("big"),
            cell("high"),
            cell("low")
        );
    }
}
