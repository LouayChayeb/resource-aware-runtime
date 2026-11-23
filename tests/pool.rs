use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use runtime::{Outcome, WorkerPool};

#[test]
fn runs_every_job() {
    let counter = Arc::new(AtomicUsize::new(0));
    let mut pool = WorkerPool::new(4);
    for i in 0..100 {
        let counter = Arc::clone(&counter);
        pool.submit(format!("job-{i}"), move || {
            counter.fetch_add(1, Ordering::SeqCst);
        });
    }
    let reports = pool.shutdown();

    assert_eq!(counter.load(Ordering::SeqCst), 100);
    assert_eq!(reports.len(), 100);
    assert!(reports.iter().all(|r| r.outcome == Outcome::Completed));
    let ids: Vec<u64> = reports.iter().map(|r| r.id).collect();
    assert_eq!(ids, (0..100).collect::<Vec<u64>>());
}

#[test]
fn never_runs_more_jobs_than_workers() {
    let running = Arc::new(AtomicUsize::new(0));
    let max_seen = Arc::new(AtomicUsize::new(0));
    let mut pool = WorkerPool::new(4);
    for i in 0..20 {
        let running = Arc::clone(&running);
        let max_seen = Arc::clone(&max_seen);
        pool.submit(format!("job-{i}"), move || {
            let now = running.fetch_add(1, Ordering::SeqCst) + 1;
            max_seen.fetch_max(now, Ordering::SeqCst);
            thread::sleep(Duration::from_millis(20));
            running.fetch_sub(1, Ordering::SeqCst);
        });
    }
    pool.shutdown();

    assert_eq!(max_seen.load(Ordering::SeqCst), 4);
}

#[test]
fn a_panicking_job_does_not_kill_its_worker() {
    // One worker, so the second job can only run if that worker survived.
    let mut pool = WorkerPool::new(1);
    pool.submit("crash", || panic!("boom"));
    pool.submit("next", || {});
    let reports = pool.shutdown();

    assert_eq!(reports[0].outcome, Outcome::Panicked("boom".to_string()));
    assert_eq!(reports[1].outcome, Outcome::Completed);
}

#[test]
fn jobs_run_in_parallel() {
    let mut pool = WorkerPool::new(4);
    let start = Instant::now();
    for i in 0..8 {
        pool.submit(format!("job-{i}"), || {
            thread::sleep(Duration::from_millis(100))
        });
    }
    pool.shutdown();

    // 8 jobs x 100 ms on 4 workers is about 200 ms. One at a time would be 800 ms.
    assert!(
        start.elapsed() < Duration::from_millis(600),
        "took {:?}",
        start.elapsed()
    );
}

/// Every other test ends with `shutdown`, which wakes all workers anyway, so
/// they all still pass if `submit` forgets to wake a sleeping worker (a lost
/// wake-up). This one checks that a job runs while the pool keeps going.
#[test]
fn a_job_submitted_to_idle_workers_runs_before_shutdown() {
    let mut pool = WorkerPool::new(2);
    thread::sleep(Duration::from_millis(50)); // both workers are now asleep
    pool.submit("wake up", || {});
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut finished = 0;
    while finished == 0 && Instant::now() < deadline {
        finished = pool.take_finished().len();
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(finished, 1, "the job never ran: no worker was woken");
    pool.shutdown();
}

#[test]
fn dropping_the_pool_still_runs_queued_jobs() {
    let counter = Arc::new(AtomicUsize::new(0));
    {
        let mut pool = WorkerPool::new(2);
        for _ in 0..10 {
            let counter = Arc::clone(&counter);
            pool.submit("job", move || {
                counter.fetch_add(1, Ordering::SeqCst);
            });
        }
    } // pool dropped here
    assert_eq!(counter.load(Ordering::SeqCst), 10);
}
