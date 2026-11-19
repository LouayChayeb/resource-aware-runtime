use std::thread;
use std::time::{Duration, Instant};

use runtime::{Outcome, WorkerPool};

const WORKERS: usize = 4;
const JOBS: usize = 12;
const JOB_TIME: Duration = Duration::from_millis(300);

fn main() {
    let mut pool = WorkerPool::new(WORKERS);
    let start = Instant::now();

    for i in 0..JOBS {
        pool.submit(format!("sleep-{i}"), || thread::sleep(JOB_TIME));
    }
    pool.submit("crash", || panic!("this job fails on purpose"));
    pool.submit("after-crash", || thread::sleep(JOB_TIME));

    let reports = pool.shutdown();
    let total = start.elapsed();

    println!();
    println!(
        "{:<4} {:<12} {:>6} {:>10} {:>10}  outcome",
        "id", "name", "worker", "waited", "ran"
    );
    for r in &reports {
        let outcome = match &r.outcome {
            Outcome::Completed => "ok".to_string(),
            Outcome::Panicked(msg) => format!("panicked: {msg}"),
        };
        println!(
            "{:<4} {:<12} {:>6} {:>10.0?} {:>10.0?}  {outcome}",
            r.id, r.name, r.worker, r.waited, r.ran
        );
    }

    let sequential = JOB_TIME * (JOBS as u32 + 1);
    println!();
    println!(
        "{} jobs on {WORKERS} workers: {total:.2?} (one at a time would take about {sequential:.2?})",
        reports.len()
    );
}
