use std::sync::mpsc;

use runtime::measure::http::get;
use runtime::{MetricsServer, PoolConfig, Requirements, SubmitError, WorkerPool};

const MIB: u64 = 1 << 20;

/// The value on the line that starts with exactly `series` (name plus labels).
fn value(text: &str, series: &str) -> f64 {
    text.lines()
        .find_map(|l| l.strip_prefix(series)?.strip_prefix(' '))
        .unwrap_or_else(|| panic!("no series {series} in:\n{text}"))
        .parse()
        .unwrap()
}

/// Occupies the pool's only worker until the returned sender is dropped.
fn occupy(pool: &mut WorkerPool) -> mpsc::Sender<()> {
    let (open_tx, open_rx) = mpsc::channel::<()>();
    let (started_tx, started_rx) = mpsc::channel();
    pool.submit("gate", move || {
        started_tx.send(()).unwrap();
        let _ = open_rx.recv();
    });
    started_rx.recv().unwrap();
    open_tx
}

#[test]
fn the_metrics_endpoint_counts_what_happened() {
    let mut pool = WorkerPool::with_config(PoolConfig {
        workers: 1,
        queue_capacity: 1,
        memory_budget: 10 * MIB,
    });
    let server = MetricsServer::start("127.0.0.1:0", pool.metrics_handle()).unwrap();

    let gate = occupy(&mut pool);
    pool.submit("fills the queue", || {});
    for _ in 0..3 {
        let r = pool.try_submit_with("refused", Requirements::default(), || {});
        assert_eq!(r, Err(SubmitError::QueueFull));
    }
    let r = pool.submit_with("too big", Requirements::reserve(20 * MIB), || {});
    assert!(matches!(r, Err(SubmitError::TooLarge { .. })));

    // While the gate job runs: one running, one queued.
    let (status, live) = get(server.addr(), "/metrics").unwrap();
    assert_eq!(status, "HTTP/1.1 200 OK");
    assert_eq!(value(&live, "runtime_jobs_running"), 1.0);
    assert_eq!(value(&live, "runtime_jobs_queued"), 1.0);
    assert_eq!(
        value(&live, "runtime_memory_budget_bytes"),
        (10 * MIB) as f64
    );

    drop(gate);
    for _ in 0..8 {
        pool.submit("ok", || {});
    }
    pool.submit("crash", || panic!("boom"));
    let handle = pool.metrics_handle();
    pool.shutdown();

    let (_, done) = get(server.addr(), "/metrics").unwrap();
    assert_eq!(done, handle.render());
    assert_eq!(value(&done, "runtime_jobs_submitted_total"), 11.0);
    assert_eq!(
        value(&done, "runtime_jobs_rejected_total{reason=\"queue_full\"}"),
        3.0
    );
    assert_eq!(
        value(&done, "runtime_jobs_rejected_total{reason=\"too_large\"}"),
        1.0
    );
    assert_eq!(
        value(&done, "runtime_jobs_finished_total{outcome=\"completed\"}"),
        10.0
    );
    assert_eq!(
        value(&done, "runtime_jobs_finished_total{outcome=\"panicked\"}"),
        1.0
    );
    assert_eq!(value(&done, "runtime_jobs_running"), 0.0);
    assert_eq!(value(&done, "runtime_jobs_queued"), 0.0);
    assert_eq!(value(&done, "runtime_job_run_seconds_count"), 11.0);
    assert_eq!(
        value(&done, "runtime_job_run_seconds_bucket{le=\"+Inf\"}"),
        11.0
    );
}

#[test]
fn histogram_buckets_never_decrease() {
    let mut pool = WorkerPool::new(4);
    for i in 0..50u64 {
        pool.submit("sleepy", move || {
            std::thread::sleep(std::time::Duration::from_millis(i % 30))
        });
    }
    let handle = pool.metrics_handle();
    pool.shutdown();

    let text = handle.render();
    let buckets: Vec<f64> = text
        .lines()
        .filter(|l| l.starts_with("runtime_job_run_seconds_bucket"))
        .map(|l| l.rsplit(' ').next().unwrap().parse().unwrap())
        .collect();
    assert_eq!(buckets.len(), 13);
    assert!(buckets.windows(2).all(|w| w[0] <= w[1]), "{buckets:?}");
    assert_eq!(*buckets.last().unwrap(), 50.0);
}

#[test]
fn other_paths_get_404() {
    let pool = WorkerPool::new(1);
    let server = MetricsServer::start("127.0.0.1:0", pool.metrics_handle()).unwrap();
    let (status, _) = get(server.addr(), "/nope").unwrap();
    assert_eq!(status, "HTTP/1.1 404 Not Found");
}
