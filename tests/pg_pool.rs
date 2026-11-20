//! The PostgreSQL connection pool. Needs the local server
//! (./scripts/postgres.sh up); without it every test prints why and passes.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use runtime::store::pg_pool::PgPool;
use runtime::store::postgres::database_url;

fn pool(max: usize, timeout: Duration) -> Option<PgPool> {
    let pool = PgPool::new(&database_url(), max, timeout, |_| Ok(()));
    // Borrow and return one connection to check the server is there.
    let reachable = pool.get().map(drop);
    match reachable {
        Ok(()) => Some(pool),
        Err(e) => {
            eprintln!("skipped: no PostgreSQL ({e}); start it with ./scripts/postgres.sh up");
            None
        }
    }
}

#[test]
fn connections_are_reused_and_never_exceed_max() {
    let Some(p) = pool(3, Duration::from_secs(10)) else {
        return;
    };
    let in_use = AtomicUsize::new(0);
    let max_in_use = AtomicUsize::new(0);
    thread::scope(|s| {
        for _ in 0..12 {
            s.spawn(|| {
                for _ in 0..20 {
                    let mut c = p.get().unwrap();
                    let now = in_use.fetch_add(1, Ordering::SeqCst) + 1;
                    max_in_use.fetch_max(now, Ordering::SeqCst);
                    c.query_one("SELECT 1", &[]).unwrap();
                    in_use.fetch_sub(1, Ordering::SeqCst);
                }
            });
        }
    });
    assert!(max_in_use.load(Ordering::SeqCst) <= 3);
    let stats = p.stats();
    assert!(stats.opened <= 3, "{stats:?}");
    assert!(
        stats.reused >= 200,
        "240 borrows, at most 3 opened: {stats:?}"
    );
    assert!(stats.waited > 0, "12 threads, 3 connections: some waited");
}

#[test]
fn borrowing_from_an_exhausted_pool_times_out() {
    let Some(p) = pool(1, Duration::from_millis(200)) else {
        return;
    };
    let _held = p.get().unwrap();
    let start = Instant::now();
    let err = p.get().err().expect("the only connection is lent out");
    assert!(err.to_string().contains("no PostgreSQL connection free"));
    assert!(start.elapsed() >= Duration::from_millis(200));
}

#[test]
fn a_returned_connection_wakes_a_waiting_borrower() {
    let Some(p) = pool(1, Duration::from_secs(5)) else {
        return;
    };
    let held = p.get().unwrap();
    thread::scope(|s| {
        let waiter = s.spawn(|| {
            let start = Instant::now();
            p.get().unwrap().query_one("SELECT 1", &[]).unwrap();
            start.elapsed()
        });
        thread::sleep(Duration::from_millis(100));
        drop(held); // back to the pool
        let waited = waiter.join().unwrap();
        assert!(waited >= Duration::from_millis(90) && waited < Duration::from_secs(2));
    });
}

#[test]
fn a_broken_connection_is_replaced() {
    let Some(p) = pool(1, Duration::from_secs(5)) else {
        return;
    };
    let victim_pid: i32 = {
        let mut c = p.get().unwrap();
        c.query_one("SELECT pg_backend_pid()", &[]).unwrap().get(0)
    };
    // Kill that connection's server process from another connection.
    let mut admin = postgres::Client::connect(&database_url(), postgres::NoTls).unwrap();
    admin
        .execute("SELECT pg_terminate_backend($1)", &[&victim_pid])
        .unwrap();
    thread::sleep(Duration::from_millis(100));

    // The next query on it fails; returning it marks it broken.
    assert!(p.get().unwrap().query_one("SELECT 1", &[]).is_err());
    // The pool throws it away and opens a working one.
    let mut fresh = p.get().unwrap();
    let pid: i32 = fresh
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0);
    assert_ne!(pid, victim_pid);
    assert_eq!(p.stats().discarded, 1);
    assert_eq!(p.open(), 1);
}

#[test]
fn every_new_connection_runs_the_init_hook() {
    let p = PgPool::new(&database_url(), 2, Duration::from_secs(5), |c| {
        c.batch_execute("SET application_name TO 'rae-pool-test'")
    });
    let Ok(mut a) = p.get() else {
        eprintln!("skipped: no PostgreSQL");
        return;
    };
    let mut b = p.get().unwrap();
    for c in [&mut a, &mut b] {
        let name: String = c.query_one("SHOW application_name", &[]).unwrap().get(0);
        assert_eq!(name, "rae-pool-test");
    }
}
