//! Checks shared by every `HistoryStore` backend: the SQLite tests and the
//! PostgreSQL tests call the same functions, so both must behave the same.
#![allow(dead_code)]

use std::process::Command;
use std::thread;
use std::time::Duration;

use runtime::{HistoryStore, JobReport, ProcessLimits, Requirements, WorkerPool};

/// Eight jobs: six that sleep 0-25 ms (named sleep-0 / sleep-1), one panic,
/// one process that exits with code 4.
pub fn sample_reports() -> Vec<JobReport> {
    let mut pool = WorkerPool::new(2);
    for i in 0..6u64 {
        pool.submit(format!("sleep-{}", i % 2), move || {
            thread::sleep(Duration::from_millis(5 * i))
        });
    }
    pool.submit("crash", || panic!("boom"));
    let mut sh = Command::new("sh");
    sh.args(["-c", "exit 4"]);
    pool.submit_process(
        "bad exit",
        Requirements::default(),
        sh,
        ProcessLimits::default(),
    )
    .unwrap();
    pool.shutdown()
}

pub fn round_trip(store: &dyn HistoryStore) {
    let run = store.start_run(2, "fifo", "test").unwrap();
    store.record(run, &sample_reports()).unwrap();

    assert_eq!(
        store.outcome_counts(run).unwrap(),
        vec![
            ("completed".to_string(), 6),
            ("failed".to_string(), 1),
            ("panicked".to_string(), 1),
        ]
    );
    assert_eq!(
        store.error_of(run, 6).unwrap(),
        Some(Some("boom".to_string()))
    );
    assert_eq!(
        store.error_of(run, 7).unwrap(),
        Some(Some("exited with code 4".to_string()))
    );
    assert_eq!(store.error_of(run, 0).unwrap(), Some(None));
    assert_eq!(store.error_of(run, 99).unwrap(), None);

    let slowest = store.slowest(3).unwrap();
    assert_eq!(slowest.len(), 3);
    assert!(slowest.windows(2).all(|w| w[0].ran >= w[1].ran));
    // Job 5 sleeps 25 ms, so the slowest job took at least that long. (Which
    // job is slowest isn't fixed: under load the process job can take longer.)
    assert!(
        slowest[0].ran >= Duration::from_millis(25),
        "{:?}",
        slowest[0]
    );
}

pub fn stats_across_runs(store: &dyn HistoryStore) {
    for label in ["first", "second"] {
        let run = store.start_run(2, "fifo", label).unwrap();
        store.record(run, &sample_reports()).unwrap();
    }
    let stats = store.stats_by_name().unwrap();
    // Failure rate first: "bad exit" and "crash" fail every time.
    assert_eq!(stats[0].failures, stats[0].runs);
    let sleep_1 = stats.iter().find(|s| s.name == "sleep-1").unwrap();
    assert_eq!((sleep_1.runs, sleep_1.failures), (6, 0));
    assert!(sleep_1.max_run >= Duration::from_millis(25));
    let runs = store.runs().unwrap();
    assert_eq!(runs.len(), 2);
    assert!(runs.iter().all(|(_, _, jobs)| *jobs == 8));
}

pub fn failed_batch_leaves_nothing(store: &dyn HistoryStore) {
    let run = store.start_run(2, "fifo", "t").unwrap();
    let mut reports = sample_reports();
    // Same (run, job id) twice violates the primary key, so the whole batch
    // must be rolled back, including the rows before the duplicate.
    reports.push(reports[0].clone());
    assert!(store.record(run, &reports).is_err());
    assert!(store.outcome_counts(run).unwrap().is_empty());
}

/// `n` copies of the sample reports with distinct ids.
pub fn many_reports(copies: u64) -> Vec<JobReport> {
    let reports = sample_reports();
    (0..copies)
        .flat_map(|k| {
            reports.iter().cloned().map(move |mut r| {
                r.id += k * 100;
                r
            })
        })
        .collect()
}
