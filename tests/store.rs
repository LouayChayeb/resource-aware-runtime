//! SQLite history store: the shared checks plus file-specific ones.

mod common;

use std::time::Instant;

use runtime::{HistoryStore, SqliteStore};

fn temp_db(name: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!("rae-{name}-{}.db", std::process::id()));
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
    }
    path
}

#[test]
fn reports_round_trip_through_the_database() {
    common::round_trip(&SqliteStore::open_in_memory().unwrap());
}

#[test]
fn stats_group_jobs_by_name_across_runs() {
    common::stats_across_runs(&SqliteStore::open_in_memory().unwrap());
}

#[test]
fn a_failed_batch_leaves_nothing_behind() {
    common::failed_batch_leaves_nothing(&SqliteStore::open_in_memory().unwrap());
}

#[test]
fn data_survives_closing_and_reopening_the_file() {
    let path = temp_db("reopen");
    let run = {
        let store = SqliteStore::open(&path).unwrap();
        let run = store.start_run(2, "fifo", "persisted").unwrap();
        store.record(run, &common::sample_reports()).unwrap();
        run
    }; // closed here
    let store = SqliteStore::open(&path).unwrap();
    assert_eq!(store.schema_version(), 1);
    assert_eq!(
        store.runs().unwrap(),
        vec![(run, "persisted".to_string(), 8)]
    );
}

#[test]
fn one_transaction_is_much_faster_than_one_per_row() {
    let store = SqliteStore::open(temp_db("speed")).unwrap();
    let many = common::many_reports(50);

    let run = store.start_run(2, "fifo", "batched").unwrap();
    let t = Instant::now();
    store.record(run, &many).unwrap();
    let batched = t.elapsed();

    let run = store.start_run(2, "fifo", "one by one").unwrap();
    let t = Instant::now();
    store.record_without_transaction(run, &many).unwrap();
    let separate = t.elapsed();

    assert!(
        separate > batched * 3,
        "batched {batched:?}, separate {separate:?}"
    );
}
