//! raed: the runtime daemon. Accepts process jobs over HTTP, keeps them in a
//! durable queue, runs them on a worker pool and records every result.
//!
//!   cargo run --release --bin raed -- [--listen 127.0.0.1:7878] [--data DIR] [--workers N]
//!
//! Then, from another terminal:
//!
//!   curl -X POST localhost:7878/jobs -d '{"name":"hello","program":"echo","args":["hi"]}'
//!   curl localhost:7878/jobs
//!   curl localhost:7878/jobs/1
//!   curl localhost:7878/metrics
//!
//! Ctrl+C stops it gracefully: running jobs finish first.

use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;

use runtime::service::{Service, ServiceConfig, stop_on_signals};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let option = |name: &str| {
        args.iter()
            .position(|a| a == name)
            .and_then(|i| args.get(i + 1).cloned())
    };
    let data = PathBuf::from(option("--data").unwrap_or_else(|| "raed-data".into()));
    std::fs::create_dir_all(&data).expect("cannot create the data directory");
    let config = ServiceConfig {
        listen: option("--listen").unwrap_or_else(|| "127.0.0.1:7878".into()),
        queue_path: data.join("queue.db"),
        history_path: data.join("history.db"),
        workers: option("--workers").map_or(4, |w| w.parse().expect("--workers must be a number")),
        max_attempts: 3,
    };

    let stop = stop_on_signals();
    let service = match Service::start(config.clone()) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("raed: cannot start: {e}");
            std::process::exit(1);
        }
    };
    println!(
        "raed listening on http://{} with {} workers, data in {}",
        service.addr(),
        config.workers,
        data.display()
    );

    while !stop.load(Ordering::SeqCst) {
        thread::sleep(Duration::from_millis(100));
    }
    println!("raed: stopping, letting running jobs finish...");
    service.stop();
    match service.wait() {
        Ok(stats) => println!(
            "raed: stopped. {} jobs succeeded, {} failed attempts, {} recovered at start",
            stats.succeeded, stats.failed_attempts, stats.recovered
        ),
        Err(e) => {
            eprintln!("raed: {e}");
            std::process::exit(1);
        }
    }
}
