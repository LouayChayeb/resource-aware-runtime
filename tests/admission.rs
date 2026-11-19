use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use runtime::{PoolConfig, Requirements, SubmitError, WorkerPool};

const MIB: u64 = 1 << 20;

fn pool(workers: usize, queue_capacity: usize, memory_budget: u64) -> WorkerPool {
    WorkerPool::with_config(PoolConfig {
        workers,
        queue_capacity,
        memory_budget,
    })
}

/// Submits a job that blocks the pool's only worker until the returned sender
/// is used (or dropped), and waits until that job has actually started.
fn occupy_worker(pool: &mut WorkerPool) -> mpsc::Sender<()> {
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
fn try_submit_refuses_when_the_queue_is_full() {
    let mut pool = pool(1, 1, u64::MAX);
    let gate = occupy_worker(&mut pool);

    pool.submit("fills the queue", || {});
    let refused = pool.try_submit_with("one too many", Requirements::default(), || {});
    assert_eq!(refused, Err(SubmitError::QueueFull));

    drop(gate);
    assert_eq!(pool.shutdown().len(), 2);
}

#[test]
fn submit_blocks_until_there_is_room() {
    let mut pool = pool(1, 1, u64::MAX);
    let gate = occupy_worker(&mut pool);
    pool.submit("fills the queue", || {});

    // Free the worker after 100 ms. Until then the next submit has to wait.
    thread::spawn(move || {
        thread::sleep(Duration::from_millis(100));
        drop(gate);
    });
    let start = Instant::now();
    pool.submit("waits for room", || {});
    assert!(
        start.elapsed() >= Duration::from_millis(90),
        "{:?}",
        start.elapsed()
    );

    assert_eq!(pool.shutdown().len(), 3);
}

#[test]
fn a_job_bigger_than_the_budget_is_rejected() {
    let mut pool = pool(2, 8, 10 * MIB);
    let result = pool.submit_with("huge", Requirements::reserve(20 * MIB), || {});
    assert_eq!(
        result,
        Err(SubmitError::TooLarge {
            requested: 20 * MIB,
            budget: 10 * MIB
        })
    );
    assert!(pool.shutdown().is_empty());
}

#[test]
fn the_memory_budget_limits_how_many_jobs_run_at_once() {
    // 4 workers, but 100 MiB only fits two 40 MiB jobs at a time.
    let mut pool = pool(4, 16, 100 * MIB);
    let running = Arc::new(AtomicUsize::new(0));
    let max_running = Arc::new(AtomicUsize::new(0));
    let reserved_now = Arc::new(AtomicU64::new(0));
    let max_reserved = Arc::new(AtomicU64::new(0));

    for i in 0..8 {
        let running = Arc::clone(&running);
        let max_running = Arc::clone(&max_running);
        let reserved_now = Arc::clone(&reserved_now);
        let max_reserved = Arc::clone(&max_reserved);
        pool.submit_with(
            format!("job-{i}"),
            Requirements::reserve(40 * MIB),
            move || {
                let n = running.fetch_add(1, Ordering::SeqCst) + 1;
                max_running.fetch_max(n, Ordering::SeqCst);
                let r = reserved_now.fetch_add(40 * MIB, Ordering::SeqCst) + 40 * MIB;
                max_reserved.fetch_max(r, Ordering::SeqCst);
                thread::sleep(Duration::from_millis(30));
                reserved_now.fetch_sub(40 * MIB, Ordering::SeqCst);
                running.fetch_sub(1, Ordering::SeqCst);
            },
        )
        .unwrap();
    }
    let reports = pool.shutdown();

    assert_eq!(reports.len(), 8);
    assert_eq!(max_running.load(Ordering::SeqCst), 2);
    assert!(max_reserved.load(Ordering::SeqCst) <= 100 * MIB);
}

#[test]
fn jobs_without_a_reservation_ignore_the_budget() {
    let mut pool = pool(4, 16, MIB);
    let running = Arc::new(AtomicUsize::new(0));
    let max_running = Arc::new(AtomicUsize::new(0));
    for _ in 0..8 {
        let running = Arc::clone(&running);
        let max_running = Arc::clone(&max_running);
        pool.submit("free", move || {
            let n = running.fetch_add(1, Ordering::SeqCst) + 1;
            max_running.fetch_max(n, Ordering::SeqCst);
            thread::sleep(Duration::from_millis(30));
            running.fetch_sub(1, Ordering::SeqCst);
        });
    }
    pool.shutdown();
    assert_eq!(max_running.load(Ordering::SeqCst), 4);
}

#[test]
fn going_over_the_reservation_is_reported() {
    let mut pool = pool(1, 4, 100 * MIB);
    pool.submit_with("honest", Requirements::reserve(8 * MIB), || {
        std::hint::black_box(vec![1u8; 4 << 20]);
    })
    .unwrap();
    pool.submit_with("liar", Requirements::reserve(MIB), || {
        std::hint::black_box(vec![1u8; 4 << 20]);
    })
    .unwrap();
    let reports = pool.shutdown();

    assert!(!reports[0].exceeded_reservation());
    assert!(reports[1].exceeded_reservation());
}
