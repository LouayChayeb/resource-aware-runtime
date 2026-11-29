use std::collections::HashSet;
use std::path::PathBuf;
use std::process::Command;
use std::thread;

use runtime::{DurableQueue, JobQueue, ProcessSpec, WorkerPool, run_queue};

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

#[test]
fn a_cancelled_queued_job_never_runs() {
    use runtime::CancelOutcome;
    let q = DurableQueue::open(temp_queue("cancel-queued"), 3).unwrap();
    let a = q.enqueue("a", &sh("true")).unwrap();
    let b = q.enqueue("b", &sh("true")).unwrap();
    assert_eq!(q.cancel(a).unwrap(), CancelOutcome::Cancelled);

    let claimed: Vec<i64> = q.claim(10).unwrap().iter().map(|j| j.id).collect();
    assert_eq!(claimed, [b], "the cancelled job is never claimed");
    q.complete(b, None).unwrap();

    assert_eq!(
        q.cancel(a).unwrap(),
        CancelOutcome::AlreadyFinished("cancelled".into())
    );
    assert_eq!(
        q.cancel(b).unwrap(),
        CancelOutcome::AlreadyFinished("done".into())
    );
    assert_eq!(q.cancel(999).unwrap(), CancelOutcome::NotFound);
    let a = &q.entries().unwrap()[0];
    assert_eq!((a.state.as_str(), a.attempts), ("cancelled", 0));
    assert_eq!(a.last_error.as_deref(), Some("cancelled before it ran"));
}

#[test]
fn a_cancelled_running_job_ends_cancelled_and_is_not_retried() {
    use runtime::CancelOutcome;
    let q = DurableQueue::open(temp_queue("cancel-running"), 3).unwrap();
    let id = q.enqueue("long", &sh("sleep 30")).unwrap();
    q.claim(1).unwrap();
    assert!(q.cancel_requested(&[id]).unwrap().is_empty());

    assert_eq!(q.cancel(id).unwrap(), CancelOutcome::Requested);
    assert_eq!(q.cancel_requested(&[id]).unwrap(), [id]);
    assert!(q.cancel_requested(&[]).unwrap().is_empty());

    // The runner killed it; the failed attempt is not retried.
    assert!(
        q.complete(id, Some("cancelled, killed by the runtime"))
            .unwrap()
    );
    let e = &q.entries().unwrap()[0];
    assert_eq!((e.state.as_str(), e.attempts), ("cancelled", 1));
    assert!(q.claim(1).unwrap().is_empty());
}

#[test]
fn a_cancelled_job_of_a_dead_runner_is_not_put_back() {
    use runtime::CancelOutcome;
    let q = DurableQueue::open(temp_queue("cancel-dead"), 3).unwrap();
    let id = q.enqueue("orphan", &sh("true")).unwrap();
    q.claim_for(1, dead_pid()).unwrap();
    assert_eq!(q.cancel(id).unwrap(), CancelOutcome::Requested);
    assert_eq!(q.recover().unwrap(), 1);
    assert_eq!(q.entries().unwrap()[0].state, "cancelled");
}

#[test]
fn the_runner_kills_a_job_cancelled_while_it_runs() {
    use runtime::CancelOutcome;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    let path = temp_queue("runner-cancel");
    let q = DurableQueue::open(&path, 3).unwrap();
    // `sleep` itself, not `sh -c`: a leftover child of sh would keep the
    // output pipe open after the kill.
    let long = q
        .enqueue("long", &ProcessSpec::new("sleep").arg("30"))
        .unwrap();
    q.enqueue("short", &sh("true")).unwrap();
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
        let other = DurableQueue::open(&path, 3).unwrap();
        let state = |id| other.entry(id).unwrap().unwrap().state;
        let deadline = Instant::now() + Duration::from_secs(5);
        while state(long) != "running" && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        let asked = Instant::now();
        assert_eq!(other.cancel(long).unwrap(), CancelOutcome::Requested);
        while state(long) != "cancelled" && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        let took = asked.elapsed();
        // Stop the runner before asserting, so a failure can't hang the test.
        stop.store(true, Ordering::SeqCst);
        let stats = runner.join().unwrap();
        assert_eq!(state(long), "cancelled", "{stats:?}");
        assert!(took < Duration::from_secs(2), "kill took {took:?}");
        assert_eq!((stats.cancelled, stats.succeeded), (1, 1), "{stats:?}");
    });
}

/// A queue file created before cancellation existed (schema version 1) is
/// upgraded on open and keeps its jobs.
#[test]
fn an_old_queue_file_is_upgraded_and_keeps_its_jobs() {
    use runtime::CancelOutcome;
    let path = temp_queue("upgrade");
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE jobs (
                id INTEGER PRIMARY KEY, name TEXT NOT NULL, program TEXT NOT NULL,
                args TEXT NOT NULL, memory INTEGER, cpu_seconds INTEGER,
                wall_timeout_ms INTEGER, cg_memory_max INTEGER, cg_cpu_percent INTEGER,
                cg_max_pids INTEGER,
                state TEXT NOT NULL DEFAULT 'queued'
                      CHECK (state IN ('queued', 'running', 'done', 'failed')),
                attempts INTEGER NOT NULL DEFAULT 0, runner_pid INTEGER, last_error TEXT);
             CREATE INDEX jobs_by_state ON jobs(state, id);
             PRAGMA user_version = 1;
             INSERT INTO jobs (name, program, args, state, attempts)
                 VALUES ('old done', 'true', '', 'done', 1),
                        ('old queued', 'true', '', 'queued', 0);",
        )
        .unwrap();
    }
    let q = DurableQueue::open(&path, 3).unwrap();
    let entries = q.entries().unwrap();
    let kept: Vec<(&str, &str)> = entries
        .iter()
        .map(|e| (e.name.as_str(), e.state.as_str()))
        .collect();
    assert_eq!(kept, [("old done", "done"), ("old queued", "queued")]);
    assert_eq!(q.cancel(entries[1].id).unwrap(), CancelOutcome::Cancelled);
}

#[test]
fn the_same_idempotency_key_never_creates_a_second_job() {
    let q = DurableQueue::open(temp_queue("idem"), 3).unwrap();
    let first = q.enqueue_keyed("a", &sh("true"), Some("order-17")).unwrap();
    assert!(first.created);
    let again = q.enqueue_keyed("a", &sh("true"), Some("order-17")).unwrap();
    assert_eq!((again.id, again.created), (first.id, false));
    let other = q.enqueue_keyed("b", &sh("true"), Some("order-18")).unwrap();
    assert!(other.created && other.id != first.id);
    // No key: every submission is a new job.
    let x = q.enqueue_keyed("c", &sh("true"), None).unwrap();
    let y = q.enqueue_keyed("c", &sh("true"), None).unwrap();
    assert!(x.created && y.created && x.id != y.id);
    assert_eq!(q.entries().unwrap().len(), 4);
}

#[test]
fn concurrent_submissions_with_one_key_create_one_job() {
    let path = temp_queue("idem-race");
    DurableQueue::open(&path, 3).unwrap();
    let results: Vec<runtime::Enqueued> = thread::scope(|s| {
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let path = &path;
                s.spawn(move || {
                    let q = DurableQueue::open(path, 3).unwrap();
                    q.enqueue_keyed("retry", &sh("true"), Some("same")).unwrap()
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    assert_eq!(
        results.iter().filter(|r| r.created).count(),
        1,
        "{results:?}"
    );
    assert!(results.iter().all(|r| r.id == results[0].id), "{results:?}");
    assert_eq!(
        DurableQueue::open(&path, 3)
            .unwrap()
            .entries()
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn a_delayed_job_is_not_claimed_before_its_time() {
    use runtime::EnqueueOptions;
    use std::time::Duration;
    let q = DurableQueue::open(temp_queue("delay"), 3).unwrap();
    let delayed = EnqueueOptions {
        delay: Some(Duration::from_millis(400)),
        ..Default::default()
    };
    let later = q.enqueue_with("later", &sh("true"), delayed).unwrap().id;
    let now = q.enqueue("now", &sh("true")).unwrap();

    let first: Vec<i64> = q.claim(10).unwrap().iter().map(|j| j.id).collect();
    assert_eq!(
        first,
        [now],
        "the delayed job waits; the one behind it doesn't"
    );
    let entry = JobQueue::entry(&q, later).unwrap().unwrap();
    assert_eq!(entry.state, "queued");
    assert!(entry.run_after_ms.is_some());

    thread::sleep(Duration::from_millis(500));
    let second: Vec<i64> = q.claim(10).unwrap().iter().map(|j| j.id).collect();
    assert_eq!(second, [later], "claimed once its time has come");
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

#[test]
fn a_failed_job_waits_longer_after_each_failure() {
    use runtime::Backoff;
    use std::time::{Duration, Instant};
    let backoff = Backoff::exponential(Duration::from_millis(200));
    let q = DurableQueue::open(temp_queue("backoff"), 4)
        .unwrap()
        .with_backoff(backoff);
    let id = q.enqueue("flaky", &sh("exit 1")).unwrap();
    for attempt in 1..=3u32 {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let claimed = q.claim(1).unwrap();
            if let Some(job) = claimed.first() {
                assert_eq!(job.attempt, attempt);
                break;
            }
            assert!(
                Instant::now() < deadline,
                "attempt {attempt} never became due"
            );
            thread::sleep(Duration::from_millis(5));
        }
        let before = now_ms();
        q.complete(id, Some("boom")).unwrap();
        let after = now_ms();

        let entry = JobQueue::entry(&q, id).unwrap().unwrap();
        assert_eq!(entry.state, "queued");
        let due = entry.run_after_ms.unwrap();
        let max = backoff.max_wait(attempt).as_millis() as i64; // 200, 400, 800
        assert!(
            due >= before + max / 2 && due <= after + max,
            "attempt {attempt}: waits {} ms, expected {}..={} ms",
            due - before,
            max / 2,
            max
        );
        assert!(q.claim(1).unwrap().is_empty(), "claimed before its time");
    }
}

#[test]
fn jitter_spreads_jobs_that_failed_together() {
    use runtime::Backoff;
    use std::collections::HashSet;
    use std::time::Duration;
    let q = DurableQueue::open(temp_queue("jitter"), 3)
        .unwrap()
        .with_backoff(Backoff::exponential(Duration::from_secs(1)));
    for i in 0..20 {
        q.enqueue(&format!("job {i}"), &sh("exit 1")).unwrap();
    }
    let before = now_ms();
    for job in q.claim(20).unwrap() {
        q.complete(job.id, Some("the database is down")).unwrap();
    }
    let after = now_ms();
    let due: Vec<i64> = q
        .entries()
        .unwrap()
        .iter()
        .map(|e| e.run_after_ms.unwrap())
        .collect();
    assert!(
        due.iter().all(|&d| d >= before + 500 && d <= after + 1000),
        "{due:?}"
    );
    let distinct: HashSet<i64> = due.iter().map(|d| d - before).collect();
    assert!(
        distinct.len() >= 15,
        "only {} different retry times: {due:?}",
        distinct.len()
    );
}

fn after(deps: &[i64]) -> runtime::EnqueueOptions<'_> {
    runtime::EnqueueOptions {
        after: deps,
        ..Default::default()
    }
}

#[test]
fn a_job_runs_only_after_the_jobs_it_waits_for() {
    let q = DurableQueue::open(temp_queue("deps"), 3).unwrap();
    let a = q.enqueue("a", &sh("true")).unwrap();
    let b = q
        .enqueue_with("b after a", &sh("true"), after(&[a]))
        .unwrap()
        .id;
    let c = q.enqueue("c, independent", &sh("true")).unwrap();

    let first: Vec<i64> = q.claim(10).unwrap().iter().map(|j| j.id).collect();
    assert_eq!(first, [a, c], "b waits for a; c, behind it, doesn't");
    assert_eq!(JobQueue::entry(&q, b).unwrap().unwrap().after, [a]);

    q.complete(a, None).unwrap();
    let second: Vec<i64> = q.claim(10).unwrap().iter().map(|j| j.id).collect();
    assert_eq!(second, [b]);
}

#[test]
fn a_job_waiting_for_a_failed_or_cancelled_job_fails_and_so_does_its_chain() {
    let q = DurableQueue::open(temp_queue("deps-fail"), 1).unwrap();
    let a = q.enqueue("a", &sh("exit 1")).unwrap();
    let b = q
        .enqueue_with("b after a", &sh("true"), after(&[a]))
        .unwrap()
        .id;
    let c = q
        .enqueue_with("c after b", &sh("true"), after(&[b]))
        .unwrap()
        .id;
    let d = q.enqueue("d", &sh("true")).unwrap();
    let e = q
        .enqueue_with("e after d", &sh("true"), after(&[d]))
        .unwrap()
        .id;
    q.cancel(d).unwrap(); // d never runs

    let claimed: Vec<i64> = q.claim(10).unwrap().iter().map(|j| j.id).collect();
    assert_eq!(claimed, [a]);
    q.complete(a, Some("exit 1")).unwrap(); // one attempt only: a is failed

    let state = |id| JobQueue::entry(&q, id).unwrap().unwrap();
    assert!(q.claim(10).unwrap().is_empty());
    assert_eq!(state(b).state, "failed");
    assert_eq!(
        state(b).last_error.as_deref(),
        Some(format!("job {a} it depends on did not succeed").as_str())
    );
    assert_eq!(
        state(e).state,
        "failed",
        "a cancelled dependency fails it too"
    );
    assert!(q.claim(10).unwrap().is_empty()); // one more link of the chain
    assert_eq!(state(c).state, "failed");
    assert_eq!(
        state(c).last_error.as_deref(),
        Some(format!("job {b} it depends on did not succeed").as_str())
    );
}

#[test]
fn only_the_owner_can_record_a_jobs_output() {
    let q = DurableQueue::open(temp_queue("output"), 3).unwrap();
    let a = q.enqueue("a", &sh("true")).unwrap();
    let b = q.enqueue("b", &sh("true")).unwrap();
    q.claim_for(1, dead_pid()).unwrap(); // a: owned by a runner that died
    q.claim(1).unwrap(); // b: ours
    let out = runtime::JobOutput {
        stdout: "hello\n".into(),
        ran_ms: 12,
        ..Default::default()
    };
    assert!(!q.record_output(a, &out).unwrap(), "not ours");
    assert!(q.output(a).unwrap().is_none());
    assert!(q.record_output(b, &out).unwrap());
    assert_eq!(q.output(b).unwrap(), Some(out));
}

#[test]
fn jobs_can_be_listed_by_state_and_page_by_page() {
    use runtime::ListFilter;
    let q = DurableQueue::open(temp_queue("list"), 3).unwrap();
    let ids: Vec<i64> = (0..10)
        .map(|i| q.enqueue(&format!("job {i}"), &sh("true")).unwrap())
        .collect();
    for job in q.claim(3).unwrap() {
        q.complete(job.id, None).unwrap();
    }
    let page = |f: ListFilter| -> Vec<i64> { q.list(&f).unwrap().iter().map(|e| e.id).collect() };

    let done = page(ListFilter {
        state: Some("done".into()),
        ..Default::default()
    });
    assert_eq!(done, ids[..3]);
    let newest = ListFilter {
        limit: Some(4),
        newest_first: true,
        ..Default::default()
    };
    let first = page(newest.clone());
    assert_eq!(first, [ids[9], ids[8], ids[7], ids[6]]);
    // The next page continues from the last id seen.
    let second = page(ListFilter {
        after: Some(*first.last().unwrap()),
        ..newest
    });
    assert_eq!(second, [ids[5], ids[4], ids[3], ids[2]]);
    let oldest = page(ListFilter {
        limit: Some(3),
        after: Some(ids[2]),
        ..Default::default()
    });
    assert_eq!(oldest, [ids[3], ids[4], ids[5]]);
    assert_eq!(
        page(ListFilter::default()),
        ids,
        "no filter: every job, oldest first"
    );
}

#[test]
fn old_finished_jobs_are_deleted_but_not_those_a_waiting_job_needs() {
    use runtime::EnqueueOptions;
    use std::time::Duration;
    let q = DurableQueue::open(temp_queue("purge"), 1).unwrap();
    let done = q.enqueue("done", &sh("true")).unwrap();
    let failed = q.enqueue("failed", &sh("exit 1")).unwrap();
    let deps = [failed];
    let waiting = q
        .enqueue_with(
            "after failed",
            &sh("true"),
            EnqueueOptions {
                after: &deps,
                ..Default::default()
            },
        )
        .unwrap()
        .id;
    let queued = q.enqueue("still queued", &sh("true")).unwrap();
    let claimed: Vec<i64> = q.claim(2).unwrap().iter().map(|j| j.id).collect();
    assert_eq!(claimed, [done, failed]);
    q.complete(done, None).unwrap();
    q.complete(failed, Some("exit 1")).unwrap(); // one attempt: failed

    let ids = || -> Vec<i64> { q.entries().unwrap().iter().map(|e| e.id).collect() };
    assert_eq!(
        q.purge_finished(Duration::from_secs(3600)).unwrap(),
        0,
        "nothing that old"
    );
    thread::sleep(Duration::from_millis(20));
    assert_eq!(q.purge_finished(Duration::from_millis(5)).unwrap(), 1);
    assert_eq!(
        ids(),
        [failed, waiting, queued],
        "failed is kept: a queued job waits on it"
    );

    // This claim first fails the waiting job (its dependency failed), then
    // hands out the one job left that can run.
    let next: Vec<i64> = q.claim(1).unwrap().iter().map(|j| j.id).collect();
    assert_eq!(next, [queued]);
    assert_eq!(
        JobQueue::entry(&q, waiting).unwrap().unwrap().state,
        "failed"
    );
    q.complete(queued, None).unwrap();
    thread::sleep(Duration::from_millis(20));
    // Now nothing waits on anything: all three finished jobs go.
    assert_eq!(q.purge_finished(Duration::from_millis(5)).unwrap(), 3);
    assert!(ids().is_empty(), "{:?}", ids());
}

fn with_priority(p: runtime::Priority) -> runtime::EnqueueOptions<'static> {
    runtime::EnqueueOptions {
        priority: p,
        ..Default::default()
    }
}

#[test]
fn higher_priorities_are_claimed_first() {
    use runtime::Priority;
    let q = DurableQueue::open(temp_queue("prio"), 3).unwrap();
    let normal = q.enqueue("normal", &sh("true")).unwrap();
    let low = q
        .enqueue_with("low", &sh("true"), with_priority(Priority::Low))
        .unwrap()
        .id;
    let high = q
        .enqueue_with("high", &sh("true"), with_priority(Priority::High))
        .unwrap()
        .id;
    let order: Vec<i64> = (0..3).map(|_| q.claim(1).unwrap()[0].id).collect();
    assert_eq!(order, [high, normal, low]);
    assert_eq!(
        JobQueue::entry(&q, high).unwrap().unwrap().priority,
        Priority::High
    );
}

#[test]
fn a_low_priority_job_that_waited_long_enough_goes_before_a_new_high_one() {
    use runtime::Priority;
    let path = temp_queue("starve");
    let q = DurableQueue::open(&path, 3).unwrap();
    let low = q
        .enqueue_with("low", &sh("true"), with_priority(Priority::Low))
        .unwrap()
        .id;
    // Pretend it was submitted 61 s ago: more than the 60 s head start that
    // high has over low.
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute(
        "UPDATE jobs SET queued_ms = queued_ms - 61000 WHERE id = ?1",
        [low],
    )
    .unwrap();
    let high = q
        .enqueue_with("high", &sh("true"), with_priority(Priority::High))
        .unwrap()
        .id;
    let order: Vec<i64> = (0..2).map(|_| q.claim(1).unwrap()[0].id).collect();
    assert_eq!(order, [low, high], "waiting long enough beats any priority");
}

#[test]
fn a_failed_job_can_be_retried_as_a_new_job() {
    use runtime::{Priority, RetryOutcome};
    let q = DurableQueue::open(temp_queue("retry"), 1).unwrap();
    let mut spec = sh("exit 3").arg("x");
    spec.limits.memory = Some(64 << 20);
    spec.limits.wall_timeout = Some(std::time::Duration::from_millis(1500));
    let old = q
        .enqueue_with("flaky", &spec, with_priority(Priority::High))
        .unwrap()
        .id;
    assert_eq!(
        q.retry(old).unwrap(),
        RetryOutcome::NotRetryable("queued".into())
    );
    q.claim(1).unwrap();
    assert!(q.complete(old, Some("exited with code 3")).unwrap());

    let RetryOutcome::Queued(new) = q.retry(old).unwrap() else {
        panic!("a failed job is retryable")
    };
    assert!(new > old);
    let again = q.claim(1).unwrap();
    assert_eq!(again.len(), 1);
    assert_eq!((again[0].id, again[0].name.as_str()), (new, "flaky"));
    assert_eq!(again[0].spec, spec, "program, arguments and limits copied");
    assert_eq!(again[0].attempt, 1, "a fresh set of attempts");
    assert_eq!(
        JobQueue::entry(&q, new).unwrap().unwrap().priority,
        Priority::High
    );
    // The old job keeps its story.
    let before = JobQueue::entry(&q, old).unwrap().unwrap();
    assert_eq!(before.state, "failed");
    assert_eq!(before.last_error.as_deref(), Some("exited with code 3"));

    assert_eq!(
        q.retry(new).unwrap(),
        RetryOutcome::NotRetryable("running".into())
    );
    assert_eq!(q.retry(999).unwrap(), RetryOutcome::NotFound);
}

/// A queue whose database "goes down" while `down` is set: every call fails.
struct Flaky {
    inner: DurableQueue,
    down: std::sync::atomic::AtomicBool,
    failed_calls: std::sync::atomic::AtomicUsize,
}

impl Flaky {
    fn check(&self) -> runtime::store::StoreResult<()> {
        use std::sync::atomic::Ordering::SeqCst;
        if self.down.load(SeqCst) {
            self.failed_calls.fetch_add(1, SeqCst);
            return Err("database unreachable (test)".into());
        }
        Ok(())
    }
}

impl JobQueue for Flaky {
    fn backend(&self) -> &'static str {
        "flaky"
    }
    fn enqueue_with(
        &self,
        name: &str,
        spec: &ProcessSpec,
        options: runtime::EnqueueOptions,
    ) -> runtime::store::StoreResult<runtime::Enqueued> {
        self.check()?;
        self.inner.enqueue_with(name, spec, options)
    }
    fn claim(
        &self,
        limit: usize,
    ) -> runtime::store::StoreResult<Vec<runtime::store::queue::ClaimedJob>> {
        self.check()?;
        self.inner.claim(limit)
    }
    fn claim_fitting(
        &self,
        limit: usize,
        fits: &mut dyn FnMut(&runtime::store::queue::Candidate) -> bool,
    ) -> runtime::store::StoreResult<Vec<runtime::store::queue::ClaimedJob>> {
        self.check()?;
        self.inner.claim_fitting(limit, fits)
    }
    fn complete(&self, id: i64, error: Option<&str>) -> runtime::store::StoreResult<bool> {
        self.check()?;
        self.inner.complete(id, error)
    }
    fn recover(&self) -> runtime::store::StoreResult<usize> {
        self.check()?;
        self.inner.recover()
    }
    fn counts(&self) -> runtime::store::StoreResult<Vec<(String, u64)>> {
        self.check()?;
        self.inner.counts()
    }
    fn list(
        &self,
        filter: &runtime::ListFilter,
    ) -> runtime::store::StoreResult<Vec<runtime::store::queue::QueueEntry>> {
        self.check()?;
        JobQueue::list(&self.inner, filter)
    }
    fn entry(
        &self,
        id: i64,
    ) -> runtime::store::StoreResult<Option<runtime::store::queue::QueueEntry>> {
        self.check()?;
        JobQueue::entry(&self.inner, id)
    }
    fn cancel(&self, id: i64) -> runtime::store::StoreResult<runtime::CancelOutcome> {
        self.check()?;
        JobQueue::cancel(&self.inner, id)
    }
    fn cancel_requested(&self, ids: &[i64]) -> runtime::store::StoreResult<Vec<i64>> {
        self.check()?;
        JobQueue::cancel_requested(&self.inner, ids)
    }
    fn retry_keyed(
        &self,
        id: i64,
        key: Option<&str>,
    ) -> runtime::store::StoreResult<runtime::RetryOutcome> {
        self.check()?;
        self.inner.retry_keyed(id, key)
    }
    fn record_output(
        &self,
        id: i64,
        output: &runtime::JobOutput,
    ) -> runtime::store::StoreResult<bool> {
        self.check()?;
        self.inner.record_output(id, output)
    }
    fn output(&self, id: i64) -> runtime::store::StoreResult<Option<runtime::JobOutput>> {
        self.check()?;
        self.inner.output(id)
    }
    fn purge_finished(
        &self,
        older_than: std::time::Duration,
    ) -> runtime::store::StoreResult<usize> {
        self.check()?;
        self.inner.purge_finished(older_than)
    }
    fn add_schedule(
        &self,
        name: &str,
        job: &str,
        every: std::time::Duration,
        anchor_ms: Option<i64>,
    ) -> runtime::store::StoreResult<runtime::Schedule> {
        self.check()?;
        self.inner.add_schedule(name, job, every, anchor_ms)
    }
    fn schedules(&self) -> runtime::store::StoreResult<Vec<runtime::Schedule>> {
        self.check()?;
        self.inner.schedules()
    }
    fn delete_schedule(&self, id: i64) -> runtime::store::StoreResult<bool> {
        self.check()?;
        self.inner.delete_schedule(id)
    }
    fn due_schedules(&self) -> runtime::store::StoreResult<Vec<(runtime::Schedule, i64)>> {
        self.check()?;
        self.inner.due_schedules()
    }
    fn advance_schedule(&self, id: i64, due_ms: i64) -> runtime::store::StoreResult<bool> {
        self.check()?;
        self.inner.advance_schedule(id, due_ms)
    }
}

#[test]
fn a_service_runner_waits_out_database_errors_and_loses_no_result() {
    use std::sync::atomic::Ordering::SeqCst;
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::time::{Duration, Instant};
    let q = Flaky {
        inner: DurableQueue::open(temp_queue("flaky"), 3).unwrap(),
        down: AtomicBool::new(false),
        failed_calls: AtomicUsize::new(0),
    };
    // Jobs that are running when the database goes down and finish while
    // it is down: their results must wait, not vanish.
    for i in 0..3 {
        q.enqueue(&format!("job {i}"), &sh("sleep 0.2")).unwrap();
    }
    let stop = AtomicBool::new(false);
    let stats = thread::scope(|s| {
        let runner = s.spawn(|| {
            let mut pool = WorkerPool::new(4);
            let stats = runtime::store::runner::serve_queue(
                &q,
                &mut pool,
                4,
                &|| stop.load(SeqCst),
                false, // a service: survive errors
                &mut |_| {},
            );
            pool.shutdown();
            stats
        });
        // Wait until all three are running, then take the database away
        // for longer than they need to finish.
        let deadline = Instant::now() + Duration::from_secs(5);
        while JobQueue::list(&q.inner, &Default::default())
            .unwrap()
            .iter()
            .any(|j| j.state != "running")
        {
            assert!(Instant::now() < deadline, "jobs never started");
            thread::sleep(Duration::from_millis(5));
        }
        q.down.store(true, SeqCst);
        thread::sleep(Duration::from_millis(700));
        q.down.store(false, SeqCst);
        // Back up: the results get saved.
        let deadline = Instant::now() + Duration::from_secs(10);
        while JobQueue::list(&q.inner, &Default::default())
            .unwrap()
            .iter()
            .any(|j| j.state != "done")
        {
            assert!(Instant::now() < deadline, "results never saved");
            thread::sleep(Duration::from_millis(20));
        }
        stop.store(true, SeqCst);
        runner.join().unwrap()
    })
    .expect("a service runner doesn't stop on database errors");
    assert!(
        q.failed_calls.load(SeqCst) > 0,
        "the database really was down"
    );
    assert!(stats.store_errors > 0);
    assert_eq!(stats.succeeded, 3, "{stats:?}");
    assert_eq!(stats.failed_attempts, 0, "each job ran once: {stats:?}");
    let all = JobQueue::list(&q.inner, &Default::default()).unwrap();
    assert!(all.iter().all(|j| j.attempts == 1), "{all:?}");
}

#[test]
fn run_queue_still_returns_the_first_database_error() {
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    let q = Flaky {
        inner: DurableQueue::open(temp_queue("flaky-batch"), 3).unwrap(),
        down: AtomicBool::new(true),
        failed_calls: AtomicUsize::new(0),
    };
    let mut pool = WorkerPool::new(1);
    assert!(run_queue(&q, &mut pool, 1).is_err());
    pool.shutdown();
}

fn in_group(group: &str) -> runtime::EnqueueOptions<'_> {
    runtime::EnqueueOptions {
        group: Some(group),
        ..Default::default()
    }
}

#[test]
fn a_group_never_runs_more_jobs_than_its_limit() {
    let limits = [("gpu".to_string(), 1), ("io".to_string(), 2)].into();
    let q = DurableQueue::open(temp_queue("groups"), 3)
        .unwrap()
        .with_groups(limits);
    let gpu: Vec<i64> = (0..3)
        .map(|i| {
            q.enqueue_with(&format!("gpu {i}"), &sh("true"), in_group("gpu"))
                .unwrap()
                .id
        })
        .collect();
    let io: Vec<i64> = (0..3)
        .map(|i| {
            q.enqueue_with(&format!("io {i}"), &sh("true"), in_group("io"))
                .unwrap()
                .id
        })
        .collect();
    let plain = q.enqueue("plain", &sh("true")).unwrap();
    // A group this runner wasn't told about: left for a runner that knows it.
    let unknown = q
        .enqueue_with("mystery", &sh("true"), in_group("mystery"))
        .unwrap()
        .id;

    // One batch with room for everything: still only 1 gpu and 2 io.
    let first: Vec<i64> = q.claim(10).unwrap().iter().map(|j| j.id).collect();
    assert_eq!(first, [gpu[0], io[0], io[1], plain]);
    assert!(q.claim(10).unwrap().is_empty(), "both groups are full");

    // A finished gpu job makes room for exactly one more.
    q.complete(gpu[0], None).unwrap();
    let next: Vec<i64> = q.claim(10).unwrap().iter().map(|j| j.id).collect();
    assert_eq!(next, [gpu[1]]);
    assert_eq!(
        JobQueue::entry(&q, gpu[1])
            .unwrap()
            .unwrap()
            .group
            .as_deref(),
        Some("gpu")
    );
    assert_eq!(
        JobQueue::entry(&q, unknown).unwrap().unwrap().state,
        "queued"
    );
}

#[test]
fn a_full_group_does_not_block_jobs_behind_it() {
    let q = DurableQueue::open(temp_queue("groups-block"), 3)
        .unwrap()
        .with_groups([("gpu".to_string(), 1)].into());
    // Many gpu jobs first, then one plain job, claimed one at a time.
    for i in 0..20 {
        q.enqueue_with(&format!("gpu {i}"), &sh("true"), in_group("gpu"))
            .unwrap();
    }
    let plain = q.enqueue("plain", &sh("true")).unwrap();
    assert_eq!(q.claim(1).unwrap()[0].name, "gpu 0");
    // gpu is full: the 19 gpu jobs ahead of "plain" are not even candidates.
    assert_eq!(q.claim(1).unwrap()[0].id, plain);
}

#[test]
fn a_repeated_retry_with_the_same_key_creates_one_job() {
    use runtime::RetryOutcome;
    let q = DurableQueue::open(temp_queue("retry-key"), 1).unwrap();
    let old = q.enqueue("flaky", &sh("exit 1")).unwrap();
    q.claim(1).unwrap();
    q.complete(old, Some("exited with code 1")).unwrap();
    let RetryOutcome::Queued(new) = q.retry_keyed(old, Some("retry-17")).unwrap() else {
        panic!("first retry creates a job")
    };
    // The client never saw the answer and asks again.
    assert_eq!(
        q.retry_keyed(old, Some("retry-17")).unwrap(),
        RetryOutcome::Existing(new)
    );
    // Without a key, every retry is a new job.
    assert!(matches!(q.retry(old).unwrap(), RetryOutcome::Queued(n) if n != new));
    assert_eq!(q.queued().unwrap(), 2);
}

#[test]
fn a_schedule_is_due_once_per_time_and_skips_missed_ones() {
    use std::time::Duration;
    let q = DurableQueue::open(temp_queue("schedules"), 3).unwrap();
    // Started 2.5 intervals ago: due at +0, +1 s and +2 s; only +2 s counts.
    let anchor = now_ms() - 2_500;
    let s = q
        .add_schedule(
            "backup",
            r#"{"program":"true"}"#,
            Duration::from_secs(1),
            Some(anchor),
        )
        .unwrap();
    let later = q
        .add_schedule(
            "later",
            "{}",
            Duration::from_secs(1),
            Some(now_ms() + 60_000),
        )
        .unwrap();
    let due = q.due_schedules().unwrap();
    assert_eq!(due.len(), 1, "a schedule that hasn't started isn't due");
    assert_eq!((due[0].0.id, due[0].1), (s.id, anchor + 2_000));

    assert!(q.advance_schedule(s.id, anchor + 2_000).unwrap());
    assert!(
        !q.advance_schedule(s.id, anchor + 2_000).unwrap(),
        "only once"
    );
    assert!(
        !q.advance_schedule(s.id, anchor + 1_000).unwrap(),
        "never backwards"
    );
    assert!(
        q.due_schedules().unwrap().is_empty(),
        "not due again until +3 s"
    );

    assert_eq!(q.schedules().unwrap().len(), 2);
    assert!(q.delete_schedule(later.id).unwrap());
    assert!(!q.delete_schedule(later.id).unwrap());
    assert_eq!(q.schedules().unwrap()[0].last_due_ms, Some(anchor + 2_000));
}

#[test]
fn claim_fitting_offers_jobs_in_order_and_takes_only_accepted_ones() {
    let q = DurableQueue::open(temp_queue("fitting"), 3)
        .unwrap()
        .with_groups([("gpu".to_string(), 1)].into());
    for name in ["a", "b", "a", "c", "a"] {
        q.enqueue(name, &sh("true")).unwrap();
    }
    let mut offered = Vec::new();
    let mut accept_a = |c: &runtime::store::queue::Candidate| {
        offered.push(c.name.to_string());
        c.name == "a"
    };
    let claimed: Vec<String> = q
        .claim_fitting(2, &mut accept_a)
        .unwrap()
        .into_iter()
        .map(|j| j.name)
        .collect();
    assert_eq!(claimed, ["a", "a"]);
    assert_eq!(
        offered,
        ["a", "b", "a"],
        "in order, and none after the limit"
    );
    assert_eq!(q.queued().unwrap(), 3);

    // A job the check refuses uses no group slot: the next gpu job gets it.
    let first_gpu = q
        .enqueue_with("train big", &sh("true"), in_group("gpu"))
        .unwrap()
        .id;
    let second_gpu = q
        .enqueue_with("train small", &sh("true"), in_group("gpu"))
        .unwrap()
        .id;
    let mut small_only = |c: &runtime::store::queue::Candidate| c.name == "train small";
    let claimed: Vec<i64> = q
        .claim_fitting(10, &mut small_only)
        .unwrap()
        .iter()
        .map(|j| j.id)
        .collect();
    assert_eq!(claimed, [second_gpu]);
    assert_eq!(
        JobQueue::entry(&q, first_gpu).unwrap().unwrap().state,
        "queued"
    );
}

/// What should be true of one job, by the rules of the queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Owner {
    Live,
    Dead,
}

#[derive(Debug, Clone)]
struct ModelJob {
    state: &'static str,
    attempts: u32,
    cancel_requested: bool,
    owner: Option<Owner>,
}

fn queued_job() -> ModelJob {
    ModelJob {
        state: "queued",
        attempts: 0,
        cancel_requested: false,
        owner: None,
    }
}

/// Random histories of submits, claims (by this process or by a dead one),
/// completions, cancels, crashes with recovery and retries, each checked
/// step by step against a tiny model of the rules. A failure prints the
/// seed and the steps up to it.
#[test]
fn random_histories_match_a_simple_model() {
    use runtime::memory::trace::SplitMix64;
    use runtime::{CancelOutcome, RetryOutcome};
    use std::collections::BTreeMap;
    let dead = dead_pid();
    let me = std::process::id() as i64;
    // 60 histories in the normal suite (a few seconds); MODEL_SEEDS=300 or
    // more for a deeper look. Both planted bugs tried so far were caught by
    // seed 2 (~/rae/history/model_mutants.sh).
    let seeds: u64 = std::env::var("MODEL_SEEDS").map_or(60, |s| s.parse().unwrap());
    for seed in 0..seeds {
        let mut rng = SplitMix64::new(seed);
        let max_attempts = 1 + rng.below(3) as u32;
        let q = DurableQueue::open(temp_queue(&format!("model-{seed}")), max_attempts).unwrap();
        let mut model: BTreeMap<i64, ModelJob> = BTreeMap::new();
        let mut steps: Vec<String> = Vec::new();
        // A known job, or now and then one that doesn't exist.
        let pick = |rng: &mut SplitMix64, model: &BTreeMap<i64, ModelJob>| -> i64 {
            if model.is_empty() || rng.below(10) == 0 {
                return 9_999;
            }
            *model
                .keys()
                .nth(rng.below(model.len() as u64) as usize)
                .unwrap()
        };
        for _ in 0..40 {
            let op = rng.below(8);
            let step = match op {
                0 | 1 => {
                    let id = q.enqueue("job", &sh("true")).unwrap();
                    model.insert(id, queued_job());
                    format!("submit -> {id}")
                }
                2 | 3 => {
                    let owner = if op == 2 { Owner::Live } else { Owner::Dead };
                    let k = 1 + rng.below(3) as usize;
                    let pid = if owner == Owner::Live { me } else { dead };
                    let got: Vec<i64> = q.claim_for(k, pid).unwrap().iter().map(|j| j.id).collect();
                    // Oldest queued first (same priority, no delays).
                    let expected: Vec<i64> = model
                        .iter()
                        .filter(|(_, m)| m.state == "queued")
                        .map(|(id, _)| *id)
                        .take(k)
                        .collect();
                    assert_eq!(
                        got,
                        expected,
                        "seed {seed}: claim {k}\n{}",
                        steps.join("\n")
                    );
                    for id in &got {
                        let m = model.get_mut(id).unwrap();
                        m.state = "running";
                        m.attempts += 1;
                        m.owner = Some(owner);
                    }
                    format!("claim {k} as {owner:?} -> {got:?}")
                }
                4 => {
                    let id = pick(&mut rng, &model);
                    let success = rng.below(2) == 0;
                    let error = (!success).then_some("exited with code 1");
                    let accepted = q.complete(id, error).unwrap();
                    let expected = model.get(&id).is_some_and(|m| m.owner == Some(Owner::Live));
                    assert_eq!(
                        accepted,
                        expected,
                        "seed {seed}: complete {id} (only the live owner may)\n{}",
                        steps.join("\n")
                    );
                    if accepted {
                        let m = model.get_mut(&id).unwrap();
                        m.owner = None;
                        m.state = if success {
                            "done"
                        } else if m.cancel_requested {
                            "cancelled"
                        } else if m.attempts >= max_attempts {
                            "failed"
                        } else {
                            "queued"
                        };
                    }
                    format!("complete {id} success={success} -> {accepted}")
                }
                5 => {
                    let id = pick(&mut rng, &model);
                    let outcome = q.cancel(id).unwrap();
                    let expected = match model.get_mut(&id) {
                        None => CancelOutcome::NotFound,
                        Some(m) if m.state == "queued" => {
                            m.state = "cancelled";
                            m.cancel_requested = true;
                            CancelOutcome::Cancelled
                        }
                        Some(m) if m.state == "running" => {
                            m.cancel_requested = true;
                            CancelOutcome::Requested
                        }
                        Some(m) => CancelOutcome::AlreadyFinished(m.state.to_string()),
                    };
                    assert_eq!(
                        outcome,
                        expected,
                        "seed {seed}: cancel {id}\n{}",
                        steps.join("\n")
                    );
                    format!("cancel {id} -> {outcome:?}")
                }
                6 => {
                    let n = q.recover().unwrap();
                    let mut expected = 0;
                    for m in model.values_mut().filter(|m| m.owner == Some(Owner::Dead)) {
                        expected += 1;
                        m.owner = None;
                        m.state = if m.cancel_requested {
                            "cancelled"
                        } else if m.attempts >= max_attempts {
                            "failed"
                        } else {
                            "queued"
                        };
                    }
                    assert_eq!(n, expected, "seed {seed}: recover\n{}", steps.join("\n"));
                    format!("recover -> {n}")
                }
                _ => {
                    let id = pick(&mut rng, &model);
                    let outcome = q.retry(id).unwrap();
                    match (model.get(&id).map(|m| m.state), &outcome) {
                        (Some("failed" | "cancelled"), RetryOutcome::Queued(new)) => {
                            model.insert(*new, queued_job());
                        }
                        (Some(state), RetryOutcome::NotRetryable(s)) if s == state => {}
                        (None, RetryOutcome::NotFound) => {}
                        (state, got) => panic!(
                            "seed {seed}: retry {id} of a {state:?} job gave {got:?}\n{}",
                            steps.join("\n")
                        ),
                    }
                    format!("retry {id} -> {outcome:?}")
                }
            };
            steps.push(step);
            // Every job, every step: state and attempts as the model says.
            let real: Vec<(i64, String, u32)> = JobQueue::list(&q, &Default::default())
                .unwrap()
                .into_iter()
                .map(|e| (e.id, e.state, e.attempts))
                .collect();
            let expected: Vec<(i64, String, u32)> = model
                .iter()
                .map(|(id, m)| (*id, m.state.to_string(), m.attempts))
                .collect();
            assert_eq!(
                real,
                expected,
                "seed {seed} (max_attempts {max_attempts})\n{}",
                steps.join("\n")
            );
        }
    }
}
