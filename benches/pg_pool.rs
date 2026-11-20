//! Three ways for 8 threads to run queries against PostgreSQL. Needs the
//! local server (./scripts/postgres.sh up).
//!
//! Run with: cargo bench --bench pg_pool

use std::sync::Mutex;
use std::thread;
use std::time::{Duration, Instant};

use postgres::{Client, NoTls};
use runtime::store::pg_pool::PgPool;
use runtime::store::postgres::database_url;

const THREADS: usize = 8;
/// Each query keeps the server busy for 1 ms, like a small real query.
const QUERY: &str = "SELECT pg_sleep(0.001)";

/// Runs `per_thread` queries on each of `THREADS` threads; returns queries/s.
fn measure(per_thread: usize, query: impl Fn() + Sync) -> f64 {
    let start = Instant::now();
    thread::scope(|s| {
        for _ in 0..THREADS {
            s.spawn(|| {
                for _ in 0..per_thread {
                    query();
                }
            });
        }
    });
    (THREADS * per_thread) as f64 / start.elapsed().as_secs_f64()
}

fn main() {
    let url = database_url();
    let Ok(shared) = Client::connect(&url, NoTls) else {
        eprintln!("no PostgreSQL at {url}: start it with ./scripts/postgres.sh up");
        return;
    };

    let t = Instant::now();
    Client::connect(&url, NoTls).unwrap();
    let connect_cost = t.elapsed();

    println!("{THREADS} threads, each query keeps the server busy ~1 ms");
    println!("opening one connection takes {connect_cost:.1?}\n");
    println!("{:<34} {:>12}", "strategy", "queries/s");

    let shared = Mutex::new(shared);
    let rate = measure(50, || {
        shared.lock().unwrap().query_one(QUERY, &[]).unwrap();
    });
    println!("{:<34} {:>12.0}", "one connection, shared (Mutex)", rate);

    let rate = measure(20, || {
        let mut c = Client::connect(&url, NoTls).unwrap();
        c.query_one(QUERY, &[]).unwrap();
    });
    println!("{:<34} {:>12.0}", "new connection per query", rate);

    for size in [2, 4, 8] {
        let pool = PgPool::new(&url, size, Duration::from_secs(30), |_| Ok(()));
        let rate = measure(50, || {
            pool.get().unwrap().query_one(QUERY, &[]).unwrap();
        });
        let s = pool.stats();
        println!(
            "{:<34} {:>12.0}   ({} opened, {} reused, {} waits)",
            format!("pool of {size}"),
            rate,
            s.opened,
            s.reused,
            s.waited
        );
    }
}
