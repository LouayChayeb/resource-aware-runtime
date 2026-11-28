use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use runtime::exec::steal::spawn;
use runtime::{Mode, StealPool};

/// Spawns a binary tree of tasks `depth` levels deep; each leaf adds 1.
fn tree(depth: u32, leaves: Arc<AtomicU64>) {
    if depth == 0 {
        leaves.fetch_add(1, Ordering::Relaxed);
        return;
    }
    let (a, b) = (Arc::clone(&leaves), leaves);
    spawn(move || tree(depth - 1, a));
    spawn(move || tree(depth - 1, b));
}

#[test]
fn every_task_of_a_spawned_tree_runs_exactly_once() {
    for mode in [Mode::Central, Mode::Stealing] {
        let pool = StealPool::new(4, mode);
        let leaves = Arc::new(AtomicU64::new(0));
        let l = Arc::clone(&leaves);
        pool.spawn(move || tree(14, l));
        pool.wait();
        assert_eq!(leaves.load(Ordering::Relaxed), 1 << 14, "{mode:?}");
        let s = pool.stats();
        // 2^15 - 1 tasks: every node of the tree.
        assert_eq!(s.local + s.stolen, (1 << 15) - 1, "{mode:?}");
    }
}

/// Like `tree`, but each leaf works for `leaf_work` (spinning, like real
/// CPU work).
fn busy_tree(depth: u32, leaf_work: Duration) {
    if depth == 0 {
        let start = Instant::now();
        while start.elapsed() < leaf_work {
            std::hint::spin_loop();
        }
        return;
    }
    spawn(move || busy_tree(depth - 1, leaf_work));
    spawn(move || busy_tree(depth - 1, leaf_work));
}

#[test]
fn idle_workers_steal_from_a_busy_one() {
    // All work starts as one task on one worker: the others can only get
    // work by stealing. The leaves must do some work: with empty ones, one
    // worker can finish all 4,095 tasks before the others are even
    // scheduled (it happened when the whole suite shared 4 cores), and
    // nothing is stolen. 4,096 × 20 µs is about 80 ms on one worker.
    let pool = StealPool::new(4, Mode::Stealing);
    pool.spawn(|| busy_tree(12, Duration::from_micros(20)));
    pool.wait();
    let s = pool.stats();
    assert!(s.stolen > 0, "{s:?}");
    assert!(s.local > s.stolen, "most tasks should stay local: {s:?}");
}

#[test]
fn a_panicking_task_does_not_stop_the_pool() {
    let pool = StealPool::new(2, Mode::Stealing);
    let done = Arc::new(AtomicU64::new(0));
    pool.spawn(|| panic!("boom"));
    for _ in 0..100 {
        let d = Arc::clone(&done);
        pool.spawn(move || {
            d.fetch_add(1, Ordering::Relaxed);
        });
    }
    pool.wait();
    assert_eq!(done.load(Ordering::Relaxed), 100);
    assert_eq!(pool.stats().panicked, 1);
}

#[test]
fn dropping_the_pool_finishes_queued_tasks() {
    let done = Arc::new(AtomicU64::new(0));
    {
        let pool = StealPool::new(3, Mode::Stealing);
        for _ in 0..1000 {
            let d = Arc::clone(&done);
            pool.spawn(move || {
                d.fetch_add(1, Ordering::Relaxed);
            });
        }
    }
    assert_eq!(done.load(Ordering::Relaxed), 1000);
}

#[test]
#[should_panic(expected = "outside a StealPool task")]
fn spawning_outside_a_pool_task_panics() {
    spawn(|| {});
}
