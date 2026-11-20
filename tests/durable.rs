use std::collections::HashSet;
use std::path::PathBuf;
use std::process::Command;
use std::thread;

use runtime::{DurableQueue, ProcessSpec, WorkerPool, run_queue};

fn temp_queue(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("rae-queue-{name}-{}.db", std::process::id()));
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
    }
    path
}

fn sh(script: &str) -> ProcessSpec {
    ProcessSpec::new("sh").arg("-c").arg(script)
}

/// The id of a process that has exited, so it is certainly not alive.
fn dead_pid() -> i64 {
    let mut child = Command::new("true").spawn().unwrap();
    let pid = child.id() as i64;
    child.wait().unwrap();
    pid
}

#[test]
fn jobs_are_claimed_oldest_first_and_completed() {
    let q = DurableQueue::open(temp_queue("basic"), 3).unwrap();
    for i in 0..5 {
        q.enqueue(&format!("job {i}"), &sh("true").arg(format!("{i}")))
            .unwrap();
    }
    let first = q.claim(2).unwrap();
    assert_eq!(
        first.iter().map(|j| j.name.as_str()).collect::<Vec<_>>(),
        ["job 0", "job 1"]
    );
    assert_eq!(
        first[0].spec.args,
        ["-c", "true", "0"],
        "args survive storage"
    );
    assert_eq!(first[0].attempt, 1);

    q.complete(first[0].id, None).unwrap();
    q.complete(first[1].id, Some("boom")).unwrap(); // retried: back to queued
    let counts = q.counts().unwrap();
    assert_eq!(counts, [("done".to_string(), 1), ("queued".to_string(), 4)]);
}

#[test]
fn concurrent_runners_never_claim_the_same_job() {
    let path = temp_queue("claims");
    {
        let q = DurableQueue::open(&path, 1).unwrap();
        for i in 0..400 {
            q.enqueue(&format!("job {i}"), &sh("true")).unwrap();
        }
    }
    // 4 runners, each with its own connection to the same file.
    let claimed: Vec<Vec<i64>> = thread::scope(|s| {
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let path = &path;
                s.spawn(move || {
                    let q = DurableQueue::open(path, 1).unwrap();
                    let mut mine = Vec::new();
                    loop {
                        let batch = q.claim(7).unwrap();
                        if batch.is_empty() {
                            return mine;
                        }
                        mine.extend(batch.iter().map(|j| j.id));
                    }
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let all: Vec<i64> = claimed.iter().flatten().copied().collect();
    let unique: HashSet<i64> = all.iter().copied().collect();
    assert_eq!(all.len(), 400);
    assert_eq!(unique.len(), 400, "a job was claimed twice");
}

#[test]
fn jobs_of_a_dead_runner_are_recovered_and_a_live_runners_are_not() {
    let q = DurableQueue::open(temp_queue("recover"), 3).unwrap();
    for i in 0..4 {
        q.enqueue(&format!("job {i}"), &sh("true")).unwrap();
    }
    q.claim_for(2, dead_pid()).unwrap(); // a runner that crashed
    q.claim(2).unwrap(); // this process: alive

    assert_eq!(q.recover().unwrap(), 2);
    let entries = q.entries().unwrap();
    let states: Vec<&str> = entries.iter().map(|e| e.state.as_str()).collect();
    assert_eq!(states, ["queued", "queued", "running", "running"]);
    assert!(entries[0].last_error.as_deref().unwrap().contains("died"));
    // Claimed again, it counts as the second attempt.
    assert_eq!(q.claim(1).unwrap()[0].attempt, 2);
}

#[test]
fn a_job_that_keeps_failing_ends_as_failed_after_max_attempts() {
    let q = DurableQueue::open(temp_queue("retries"), 3).unwrap();
    q.enqueue("always fails", &sh("exit 1")).unwrap();
    for attempt in 1..=3 {
        let job = q.claim(1).unwrap().remove(0);
        assert_eq!(job.attempt, attempt);
        q.complete(job.id, Some("exited with code 1")).unwrap();
    }
    assert!(q.claim(1).unwrap().is_empty());
    let e = &q.entries().unwrap()[0];
    assert_eq!((e.state.as_str(), e.attempts), ("failed", 3));
}

#[test]
fn the_runner_finishes_everything_retrying_flaky_jobs() {
    let q = DurableQueue::open(temp_queue("runner"), 3).unwrap();
    let marker = std::env::temp_dir().join(format!("rae-flaky-{}", std::process::id()));
    let _ = std::fs::remove_file(&marker);
    for i in 0..10 {
        q.enqueue(&format!("ok {i}"), &sh("sleep 0.01")).unwrap();
    }
    // Fails the first time (creates the marker), succeeds the second.
    let flaky = format!("[ -e {0} ] || {{ touch {0}; exit 1; }}", marker.display());
    q.enqueue("flaky", &sh(&flaky)).unwrap();
    q.enqueue("broken", &sh("exit 2")).unwrap();

    let mut pool = WorkerPool::new(4);
    let stats = run_queue(&q, &mut pool, 8).unwrap();
    pool.shutdown();
    let _ = std::fs::remove_file(&marker);

    assert_eq!(stats.succeeded, 11);
    assert_eq!(stats.failed_attempts, 1 + 3); // flaky once, broken three times
    let entries = q.entries().unwrap();
    let flaky = entries.iter().find(|e| e.name == "flaky").unwrap();
    assert_eq!((flaky.state.as_str(), flaky.attempts), ("done", 2));
    let broken = entries.iter().find(|e| e.name == "broken").unwrap();
    assert_eq!((broken.state.as_str(), broken.attempts), ("failed", 3));
    assert_eq!(broken.last_error.as_deref(), Some("exited with code 2"));
}

#[test]
fn a_running_runner_recovers_jobs_of_a_runner_that_dies_later() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    let path = temp_queue("late-death");
    let q = DurableQueue::open(&path, 3).unwrap();
    let stop = AtomicBool::new(false);
    thread::scope(|s| {
        let runner = s.spawn(|| {
            let mut pool = WorkerPool::new(2);
            let stats = runtime::store::runner::serve_queue(
                &q,
                &mut pool,
                4,
                &|| stop.load(Ordering::SeqCst),
                false,
                &mut |_| {},
            )
            .unwrap();
            pool.shutdown();
            stats
        });
        // After the runner started: another runner claims two jobs and dies.
        let other = DurableQueue::open(&path, 3).unwrap();
        other.enqueue("orphan 1", &sh("true")).unwrap();
        other.enqueue("orphan 2", &sh("true")).unwrap();
        // Take them before the running runner does (it may already have).
        let taken = other.claim_for(2, dead_pid()).unwrap().len();

        let deadline = Instant::now() + Duration::from_secs(5);
        let mut all_done = false;
        while !all_done && Instant::now() < deadline {
            all_done = q.entries().unwrap().iter().all(|e| e.state == "done");
            thread::sleep(Duration::from_millis(20));
        }
        // Stop the runner before any assertion, so a failure ends the test
        // instead of leaving the runner thread waiting forever.
        stop.store(true, Ordering::SeqCst);
        let stats = runner.join().unwrap();
        assert!(all_done, "orphans never recovered: {stats:?}");
        assert_eq!(stats.recovered, taken, "{stats:?}");
        assert_eq!(stats.succeeded, 2);
    });
}
