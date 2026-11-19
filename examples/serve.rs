//! Keeps a pool busy with a random mix of jobs and serves its metrics for
//! Prometheus at http://127.0.0.1:9898/metrics (also reachable from Windows).
//!
//! Run with: cargo run --release --example serve -- [seconds] [port]
//! Default: 120 seconds, port 9898.

use std::hint::black_box;
use std::thread;
use std::time::{Duration, Instant};

use runtime::memory::trace::SplitMix64;
use runtime::{
    MetricsServer, PoolConfig, Priority, PriorityAging, Requirements, SubmitError, WorkerPool,
    scratch,
};

const MIB: u64 = 1 << 20;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let seconds: u64 = args.first().map_or(120, |s| s.parse().expect("seconds"));
    let port: u16 = args.get(1).map_or(9898, |s| s.parse().expect("port"));

    let mut pool = WorkerPool::with_scheduler(
        PoolConfig {
            workers: 4,
            queue_capacity: 32,
            memory_budget: 256 * MIB,
        },
        Box::new(PriorityAging::new(Duration::from_millis(500), 8)),
    );
    let server = MetricsServer::start(&format!("127.0.0.1:{port}"), pool.metrics_handle())
        .expect("could not start the metrics server");
    println!(
        "metrics at http://{}/metrics for {seconds} s",
        server.addr()
    );

    // The simulated failures would each print a panic message; they are
    // counted in the metrics instead.
    std::panic::set_hook(Box::new(|_| {}));

    let mut rng = SplitMix64::new(7);
    let start = Instant::now();
    let mut last_report = Instant::now();
    let (mut accepted, mut refused) = (0u64, 0u64);

    while start.elapsed() < Duration::from_secs(seconds) {
        // Load comes in waves: busy for 10 s, calm for 10 s.
        let busy = (start.elapsed().as_secs() / 10).is_multiple_of(2);
        let pause = if busy { 2 } else { 25 };
        thread::sleep(Duration::from_millis(pause + rng.below(10)));

        let kind = rng.below(10);
        let priority = [Priority::Low, Priority::Normal, Priority::High][rng.below(3) as usize];
        let millis = 5 + rng.below(150);
        let (requirements, job): (Requirements, Box<dyn FnOnce() + Send>) = match kind {
            // Waits, like a job doing I/O.
            0..5 => (
                Requirements::default().with_priority(priority),
                Box::new(move || thread::sleep(Duration::from_millis(millis))),
            ),
            // Burns CPU.
            5..8 => (
                Requirements::default().with_priority(priority),
                Box::new(move || {
                    let end = Instant::now() + Duration::from_millis(millis / 2);
                    while Instant::now() < end {
                        black_box(0);
                    }
                }),
            ),
            // Uses memory from the heap and the scratch arena.
            8 => (
                Requirements::reserve(64 * MIB).with_priority(priority),
                Box::new(move || {
                    black_box(vec![1u8; 32 << 20]);
                    scratch(|a| black_box(a.alloc_slice_fill(16 << 20, 1u8).len()));
                    thread::sleep(Duration::from_millis(millis));
                }),
            ),
            // Fails now and then.
            _ => (
                Requirements::default(),
                Box::new(|| panic!("simulated failure")),
            ),
        };
        match pool.try_submit_with("load", requirements, job) {
            Ok(_) => accepted += 1,
            Err(SubmitError::QueueFull) => refused += 1,
            Err(e) => panic!("{e}"),
        }

        if last_report.elapsed() >= Duration::from_secs(5) {
            println!(
                "{:>4} s  accepted {accepted:>6}  refused {refused:>6}  queued {:>3}",
                start.elapsed().as_secs(),
                pool.queued()
            );
            last_report = Instant::now();
        }
    }
    pool.shutdown();
    drop(server);
}
