use std::collections::HashMap;
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use runtime::{
    Fifo, PoolConfig, Priority, PriorityAging, Requirements, Scheduler, SkipAhead, WorkerPool,
};

const MIB: u64 = 1 << 20;

type StartTimes = Arc<Mutex<HashMap<String, Instant>>>;

fn pool(workers: usize, budget: u64, scheduler: Box<dyn Scheduler>) -> WorkerPool {
    WorkerPool::with_scheduler(
        PoolConfig {
            workers,
            queue_capacity: 64,
            memory_budget: budget,
        },
        scheduler,
    )
}

/// Submits a job that records when it started.
fn submit(pool: &mut WorkerPool, starts: &StartTimes, name: &str, req: Requirements) {
    let starts = Arc::clone(starts);
    let key = name.to_string();
    pool.submit_with(name, req, move || {
        starts.lock().unwrap().insert(key, Instant::now());
    })
    .unwrap();
}

/// Submits a job that holds `memory` and a worker until the returned sender is
/// dropped, and waits until it has started.
fn occupy(pool: &mut WorkerPool, memory: u64) -> mpsc::Sender<()> {
    let (open_tx, open_rx) = mpsc::channel::<()>();
    let (started_tx, started_rx) = mpsc::channel();
    pool.submit_with("gate", Requirements::reserve(memory), move || {
        started_tx.send(()).unwrap();
        let _ = open_rx.recv();
    })
    .unwrap();
    started_rx.recv().unwrap();
    open_tx
}

/// Budget 100 MiB, 2 workers. A 60 MiB gate job is running, then a 60 MiB
/// "big" job (doesn't fit yet) and a 10 MiB "small" job (fits) are queued.
/// Returns the start times and the moment the gate opened.
fn big_then_small(scheduler: Box<dyn Scheduler>) -> (HashMap<String, Instant>, Instant) {
    let starts: StartTimes = Arc::default();
    let mut pool = pool(2, 100 * MIB, scheduler);
    let gate = occupy(&mut pool, 60 * MIB);
    submit(&mut pool, &starts, "big", Requirements::reserve(60 * MIB));
    submit(&mut pool, &starts, "small", Requirements::reserve(10 * MIB));

    std::thread::sleep(Duration::from_millis(50));
    let opened = Instant::now();
    drop(gate);
    pool.shutdown();

    let starts = starts.lock().unwrap().clone();
    (starts, opened)
}

#[test]
fn fifo_makes_the_small_job_wait_behind_the_big_one() {
    let (starts, opened) = big_then_small(Box::new(Fifo::default()));
    assert!(
        starts["small"] > opened,
        "small started before the gate opened"
    );
}

#[test]
fn skip_ahead_starts_the_small_job_while_the_big_one_waits() {
    let (starts, opened) = big_then_small(Box::new(SkipAhead::new(10)));
    assert!(
        starts["small"] < opened,
        "small should not wait for the gate"
    );
    assert!(
        starts["big"] > opened,
        "big can't start before memory is freed"
    );
}

#[test]
fn skip_ahead_stops_skipping_after_max_skips() {
    let starts: StartTimes = Arc::default();
    let mut pool = pool(2, 100 * MIB, Box::new(SkipAhead::new(2)));
    let gate = occupy(&mut pool, 60 * MIB);
    submit(&mut pool, &starts, "big", Requirements::reserve(60 * MIB));
    for i in 1..=5 {
        submit(
            &mut pool,
            &starts,
            &format!("small-{i}"),
            Requirements::reserve(10 * MIB),
        );
    }

    std::thread::sleep(Duration::from_millis(50));
    let opened = Instant::now();
    drop(gate);
    pool.shutdown();

    let starts = starts.lock().unwrap();
    // Two small jobs may pass the big one, then everything waits for it.
    assert!(starts["small-1"] < opened);
    assert!(starts["small-2"] < opened);
    for i in 3..=5 {
        assert!(
            starts[&format!("small-{i}")] > opened,
            "small-{i} skipped too"
        );
    }
}

#[test]
fn priority_runs_high_first() {
    let starts: StartTimes = Arc::default();
    let mut pool = pool(
        1,
        u64::MAX,
        Box::new(PriorityAging::new(Duration::from_secs(3600), 0)),
    );
    let gate = occupy(&mut pool, 0);
    for (name, priority) in [
        ("low", Priority::Low),
        ("normal", Priority::Normal),
        ("high", Priority::High),
    ] {
        submit(
            &mut pool,
            &starts,
            name,
            Requirements::default().with_priority(priority),
        );
    }
    drop(gate);
    pool.shutdown();

    let starts = starts.lock().unwrap();
    assert!(starts["high"] < starts["normal"]);
    assert!(starts["normal"] < starts["low"]);
}

#[test]
fn aging_lets_a_long_waiting_low_job_go_first() {
    let starts: StartTimes = Arc::default();
    let mut pool = pool(
        1,
        u64::MAX,
        Box::new(PriorityAging::new(Duration::from_millis(10), 0)),
    );
    let gate = occupy(&mut pool, 0);
    submit(
        &mut pool,
        &starts,
        "old-low",
        Requirements::default().with_priority(Priority::Low),
    );
    // 60 ms of waiting is worth 6 levels, more than the 2 between Low and High.
    std::thread::sleep(Duration::from_millis(60));
    submit(
        &mut pool,
        &starts,
        "new-high",
        Requirements::default().with_priority(Priority::High),
    );
    drop(gate);
    pool.shutdown();

    let starts = starts.lock().unwrap();
    assert!(starts["old-low"] < starts["new-high"]);
}
