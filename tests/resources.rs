use std::hint::black_box;
use std::thread;
use std::time::{Duration, Instant};

use runtime::{JobReport, WorkerPool};

const MIB: u64 = 1 << 20;

fn run_one(work: impl FnOnce() + Send + 'static) -> JobReport {
    let mut pool = WorkerPool::new(1);
    pool.submit("job", work);
    pool.shutdown().remove(0)
}

fn spin_for(d: Duration) {
    let start = Instant::now();
    while start.elapsed() < d {
        black_box(0);
    }
}

#[test]
fn sleeping_uses_almost_no_cpu() {
    let r = run_one(|| thread::sleep(Duration::from_millis(100)));
    assert!(r.ran >= Duration::from_millis(100));
    // A spinning job is on the CPU ~100% of its run time; a sleeping one
    // should be on it for a small fraction. Not ~0: Linux charges CPU time in
    // coarse ticks, and on a busy machine (4-core CI runners, many test
    // threads) a thread that just woke up can be charged a few ticks.
    assert!(
        r.usage.cpu < r.ran / 4,
        "cpu = {:?} of {:?} run time",
        r.usage.cpu,
        r.ran
    );
}

#[test]
fn spinning_uses_cpu_for_most_of_its_run_time() {
    let r = run_one(|| spin_for(Duration::from_millis(100)));
    assert!(
        r.usage.cpu >= Duration::from_millis(50),
        "cpu = {:?}",
        r.usage.cpu
    );
    // CPU time can't really exceed wall time on one thread, but the two clocks
    // are read separately and WSL2's CPU accounting is coarse, so allow 10%.
    assert!(
        r.usage.cpu <= r.ran.mul_f64(1.1),
        "cpu = {:?}, ran = {:?}",
        r.usage.cpu,
        r.ran
    );
}

#[test]
fn freed_memory_counts_as_allocated_and_peak_but_not_retained() {
    let r = run_one(|| {
        let v = vec![1u8; 10 << 20];
        black_box(&v);
    });
    assert!(r.usage.allocated >= 10 * MIB);
    assert!(r.usage.peak >= 10 * MIB);
    assert!(
        r.usage.retained.abs() < 4096,
        "retained = {}",
        r.usage.retained
    );
}

#[test]
fn leaked_memory_shows_as_retained() {
    let r = run_one(|| std::mem::forget(black_box(vec![0u8; 3 << 20])));
    assert!(r.usage.retained >= (3 * MIB) as i64);
}

#[test]
fn peak_is_the_highest_point_not_the_sum() {
    // Ten 1 MiB buffers, each freed before the next one: 10 MiB allocated,
    // but never more than about 1 MiB held at once.
    let r = run_one(|| {
        for _ in 0..10 {
            black_box(vec![1u8; 1 << 20]);
        }
    });
    assert!(r.usage.allocated >= 10 * MIB);
    assert!(r.usage.peak < 2 * MIB, "peak = {}", r.usage.peak);
}

#[test]
fn jobs_on_the_same_worker_are_measured_separately() {
    let mut pool = WorkerPool::new(1);
    pool.submit("big", || {
        black_box(vec![1u8; 8 << 20]);
    });
    pool.submit("small", || {
        black_box(vec![1u8; 1024]);
    });
    let reports = pool.shutdown();
    assert!(reports[0].usage.allocated >= 8 * MIB);
    assert!(reports[1].usage.allocated < 64 * 1024);
}
