//! A runner is killed in the middle of its work, and a new one picks up
//! where it left off.
//!
//! 1. Enqueue 20 jobs. Each sleeps 0.2 s, then appends its number to a log.
//! 2. Start a runner as a separate process, and kill it with SIGKILL (no
//!    chance to clean up) 0.5 s later.
//! 3. Start a new runner: it finds the dead runner's jobs, puts them back,
//!    and finishes the queue.
//! 4. Count how often each job ran: some ran twice (at-least-once).
//!
//! Run with: cargo run --release --example durable

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::Duration;

use runtime::store::StoreResult;
use runtime::{DurableQueue, ProcessSpec, WorkerPool, run_queue};

const JOBS: usize = 20;
const MAX_ATTEMPTS: u32 = 3;

fn main() -> StoreResult<()> {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("runner") {
        // Child mode: just run the queue.
        let queue = DurableQueue::open(&args[2], MAX_ATTEMPTS)?;
        let mut pool = WorkerPool::new(4);
        run_queue(&queue, &mut pool, 4)?;
        pool.shutdown();
        return Ok(());
    }

    let dir = std::env::temp_dir();
    let db = dir.join(format!("rae-durable-{}.db", std::process::id()));
    let log = dir.join(format!("rae-durable-{}.log", std::process::id()));
    cleanup(&db, &log);

    let queue = DurableQueue::open(&db, MAX_ATTEMPTS)?;
    for i in 0..JOBS {
        let script = format!("sleep 0.2; echo {i} >> {}", log.display());
        queue.enqueue(
            &format!("job {i:02}"),
            &ProcessSpec::new("sh").arg("-c").arg(script),
        )?;
    }
    println!("1. enqueued {JOBS} jobs");

    let mut runner = Command::new(std::env::current_exe()?)
        .arg("runner")
        .arg(&db)
        .spawn()?;
    thread::sleep(Duration::from_millis(500));
    runner.kill()?; // SIGKILL
    runner.wait()?;
    println!("2. runner {} killed with SIGKILL after 0.5 s", runner.id());
    print_counts("   queue now:", &queue)?;

    let mut pool = WorkerPool::new(4);
    let stats = run_queue(&queue, &mut pool, 4)?;
    pool.shutdown();
    println!(
        "3. new runner: recovered {} orphaned jobs, ran {} to completion",
        stats.recovered, stats.succeeded
    );
    print_counts("   queue now:", &queue)?;

    // Jobs the dead runner had started keep running as orphaned processes
    // and may still write to the log; give them a moment.
    thread::sleep(Duration::from_millis(400));
    let mut runs: BTreeMap<usize, usize> = BTreeMap::new();
    for line in std::fs::read_to_string(&log)?.lines() {
        *runs.entry(line.trim().parse()?).or_default() += 1;
    }
    let twice: Vec<String> = runs
        .iter()
        .filter(|&(_, &n)| n > 1)
        .map(|(job, n)| format!("job {job:02} ×{n}"))
        .collect();
    println!(
        "4. every job ran at least once: {}; ran more than once: {}",
        runs.len() == JOBS,
        if twice.is_empty() {
            "none".to_string()
        } else {
            twice.join(", ")
        }
    );
    println!(
        "   (they were running when the runner died, so the queue couldn't know they had finished)"
    );

    cleanup(&db, &log);
    Ok(())
}

fn print_counts(label: &str, queue: &DurableQueue) -> StoreResult<()> {
    let counts: Vec<String> = queue
        .counts()?
        .into_iter()
        .map(|(state, n)| format!("{n} {state}"))
        .collect();
    println!("{label} {}", counts.join(", "));
    Ok(())
}

fn cleanup(db: &Path, log: &PathBuf) {
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", db.display()));
    }
    let _ = std::fs::remove_file(log);
}
