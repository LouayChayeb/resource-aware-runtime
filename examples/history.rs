//! Runs a mixed batch of jobs, saves every result to a database, then queries
//! the history of all runs so far. Run it several times and the history grows.
//!
//!   cargo build --release
//!   cargo run --release --example history              # SQLite: runtime.db
//!   ./scripts/postgres.sh up
//!   cargo run --release --example history -- postgres  # PostgreSQL
//!
//! Look inside with: sqlite3 runtime.db "SELECT * FROM runs"
//!               or: ./scripts/postgres.sh psql, then SELECT * FROM rae.runs;

use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

use runtime::memory::trace::SplitMix64;
use runtime::store::StoreResult;
use runtime::store::postgres::database_url;
use runtime::{
    HistoryStore, JobReport, PgStore, ProcessLimits, Requirements, SqliteStore, WorkerPool,
};

fn main() -> StoreResult<()> {
    std::panic::set_hook(Box::new(|_| {}));
    let backend = std::env::args().nth(1).unwrap_or_else(|| "sqlite".into());
    let store: Box<dyn HistoryStore> = match backend.as_str() {
        "sqlite" => Box::new(SqliteStore::open("runtime.db")?),
        "postgres" => Box::new(PgStore::connect(&database_url(), "rae")?),
        other => return Err(format!("unknown backend {other:?}: use sqlite or postgres").into()),
    };
    println!("backend: {}\n", store.backend());

    run_workload(store.as_ref())?;
    print_history(store.as_ref())?;
    insert_speed(&backend)?;
    Ok(())
}

fn run_workload(store: &dyn HistoryStore) -> StoreResult<()> {
    let mut pool = WorkerPool::new(4);
    let seed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs();
    let run = store.start_run(pool.size(), pool.scheduler_name(), &format!("seed {seed}"))?;
    let mut rng = SplitMix64::new(seed);

    for i in 0..200 {
        match rng.below(10) {
            0..6 => {
                let ms = rng.below(30);
                pool.submit("resize image", move || {
                    thread::sleep(Duration::from_millis(ms))
                });
            }
            6..8 => {
                let ms = 20 + rng.below(80);
                pool.submit("build report", move || {
                    thread::sleep(Duration::from_millis(ms))
                });
            }
            8 => {
                let fail = rng.below(4) == 0;
                pool.submit("sync account", move || {
                    if fail {
                        panic!("remote timed out");
                    }
                });
            }
            _ => {
                let mut sh = Command::new("sh");
                sh.args(["-c", if i % 3 == 0 { "exit 1" } else { "true" }]);
                pool.submit_process(
                    "cleanup script",
                    Requirements::default(),
                    sh,
                    ProcessLimits::default(),
                )?;
            }
        }
        // Save what has finished so far, in batches, while jobs keep running.
        if i % 50 == 49 {
            store.record(run, &pool.take_finished())?;
        }
    }
    store.record(run, &pool.shutdown())?;

    println!("this run ({run}):");
    for (outcome, n) in store.outcome_counts(run)? {
        println!("  {outcome:<10} {n}");
    }
    Ok(())
}

fn print_history(store: &dyn HistoryStore) -> StoreResult<()> {
    println!("\nall runs:");
    for (id, label, jobs) in store.runs()? {
        println!("  run {id:<3} {jobs:>4} jobs  {label}");
    }

    println!("\nby job name, all runs (worst failure rate first):");
    println!(
        "  {:<15} {:>5} {:>8} {:>10} {:>10} {:>10}",
        "name", "jobs", "failed", "avg wait", "avg run", "max run"
    );
    for s in store.stats_by_name()? {
        println!(
            "  {:<15} {:>5} {:>7.1}% {:>10.1?} {:>10.1?} {:>10.1?}",
            s.name,
            s.runs,
            100.0 * s.failures as f64 / s.runs as f64,
            s.avg_wait,
            s.avg_run,
            s.max_run
        );
    }

    println!("\n3 slowest jobs ever:");
    for j in store.slowest(3)? {
        println!(
            "  run {} job {:<4} {:<15} ran {:>8.1?}  ({})",
            j.run_id, j.job_id, j.name, j.ran, j.outcome
        );
    }
    Ok(())
}

/// How the way rows are sent changes the cost, measured in a throwaway
/// database so the history above stays clean.
fn insert_speed(backend: &str) -> StoreResult<()> {
    let reports: Vec<JobReport> = {
        let mut pool = WorkerPool::new(4);
        for _ in 0..500 {
            pool.submit("tiny", || {});
        }
        pool.shutdown()
    };
    let timed = |f: &dyn Fn() -> StoreResult<()>| -> StoreResult<Duration> {
        let t = Instant::now();
        f()?;
        Ok(t.elapsed())
    };

    if backend == "sqlite" {
        let path = std::env::temp_dir().join(format!("rae-speed-{}.db", std::process::id()));
        let store = SqliteStore::open(&path)?;
        let (a, b) = (
            store.start_run(4, "fifo", "a")?,
            store.start_run(4, "fifo", "b")?,
        );
        let batched = timed(&|| store.record(a, &reports))?;
        let separate = timed(&|| store.record_without_transaction(b, &reports))?;
        println!(
            "\ninserting 500 rows: one transaction {batched:.1?}, one transaction per row \
             {separate:.1?} ({:.0}x slower: each commit waits for the disk)",
            separate.as_secs_f64() / batched.as_secs_f64()
        );
        drop(store);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    } else {
        let store = PgStore::connect(&database_url(), "rae_speed_test")?;
        let (a, b) = (
            store.start_run(4, "fifo", "a")?,
            store.start_run(4, "fifo", "b")?,
        );
        let batched = timed(&|| store.record(a, &reports))?;
        let row_by_row = timed(&|| store.record_row_by_row(b, &reports))?;
        println!(
            "\ninserting 500 rows: one statement {batched:.1?}, one statement per row \
             {row_by_row:.1?} ({:.0}x slower: each statement is a network round trip)",
            row_by_row.as_secs_f64() / batched.as_secs_f64()
        );
        store.drop_schema()?;
    }
    Ok(())
}
