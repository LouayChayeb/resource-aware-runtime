//! PostgreSQL history store: the same shared checks as SQLite, plus what only
//! a server database can do. Needs the local server:
//!
//!   ./scripts/postgres.sh up
//!
//! Without it, every test prints why and passes without checking.

mod common;

use std::sync::atomic::{AtomicU32, Ordering};
use std::thread;

use runtime::store::postgres::database_url;
use runtime::{HistoryStore, PgStore};

static NEXT: AtomicU32 = AtomicU32::new(0);

/// A fresh schema per test, so tests running in parallel can't see each
/// other's rows. `None` (and a message) if the server isn't reachable.
fn fresh_store() -> Option<PgStore> {
    let schema = format!(
        "test_{}_{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    match PgStore::connect(&database_url(), &schema) {
        Ok(store) => Some(store),
        Err(e) => {
            eprintln!("skipped: no PostgreSQL ({e}); start it with ./scripts/postgres.sh up");
            None
        }
    }
}

/// Drops the test schema when it goes out of scope, which also happens while
/// a failing test unwinds, so a failed test leaves nothing behind.
struct Cleanup(Option<PgStore>);

impl Drop for Cleanup {
    fn drop(&mut self) {
        if let Some(store) = self.0.take() {
            let _ = store.drop_schema();
        }
    }
}

/// Runs `check` on a fresh store and drops its schema afterwards.
fn with_store(check: impl FnOnce(&PgStore)) {
    if let Some(store) = fresh_store() {
        let guard = Cleanup(Some(store));
        check(guard.0.as_ref().unwrap());
    }
}

#[test]
fn reports_round_trip_through_the_database() {
    with_store(|s| common::round_trip(s));
}

#[test]
fn stats_group_jobs_by_name_across_runs() {
    with_store(|s| common::stats_across_runs(s));
}

#[test]
fn a_failed_batch_leaves_nothing_behind() {
    with_store(|s| common::failed_batch_leaves_nothing(s));
}

#[test]
fn reconnecting_finds_the_data_and_does_not_migrate_twice() {
    with_store(|s| {
        let run = s.start_run(2, "fifo", "kept").unwrap();
        s.record(run, &common::sample_reports()).unwrap();

        let again = PgStore::connect(&database_url(), s.schema()).unwrap();
        assert_eq!(again.schema_version().unwrap(), 1);
        assert_eq!(again.runs().unwrap(), vec![(run, "kept".to_string(), 8)]);
    });
}

#[test]
fn many_connections_can_set_up_and_write_at_the_same_time() {
    with_store(|s| {
        let schema = s.schema().to_string();
        // 8 connections start at once: all race to migrate the same schema
        // (the advisory lock serialises them), then all write concurrently.
        thread::scope(|scope| {
            for t in 0..8 {
                let schema = schema.clone();
                scope.spawn(move || {
                    let store = PgStore::connect(&database_url(), &schema).unwrap();
                    let run = store.start_run(1, "fifo", &format!("writer {t}")).unwrap();
                    store.record(run, &common::many_reports(25)).unwrap();
                });
            }
        });
        let runs = s.runs().unwrap();
        assert_eq!(runs.len(), 8);
        assert!(runs.iter().all(|(_, _, jobs)| *jobs == 200));
        assert_eq!(s.schema_version().unwrap(), 1);
    });
}

#[test]
fn schema_names_are_validated() {
    let bad = PgStore::connect(&database_url(), "x; DROP TABLE runs");
    assert!(bad.is_err());
}
