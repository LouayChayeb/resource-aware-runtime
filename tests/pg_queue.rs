//! The PostgreSQL job queue. Needs the local server (./scripts/postgres.sh up);
//! without it every test prints why and passes without checking.

use std::collections::HashSet;
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread;
use std::time::Duration;

use runtime::store::postgres::database_url;
use runtime::{JobQueue, PgQueue, ProcessSpec, WorkerPool, run_queue};

static NEXT: AtomicU32 = AtomicU32::new(0);

/// A fresh schema name per test, dropped again by `Cleanup`.
struct Cleanup(String);

impl Drop for Cleanup {
    fn drop(&mut self) {
        if let Ok(mut c) = postgres::Client::connect(&database_url(), postgres::NoTls) {
            let _ = c.batch_execute(&format!("DROP SCHEMA IF EXISTS {} CASCADE", self.0));
        }
    }
}

fn schema() -> Option<Cleanup> {
    let name = format!(
        "qtest_{}_{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    match PgQueue::connect(&database_url(), &name, Duration::from_secs(30), 3) {
        Ok(_) => Some(Cleanup(name)),
        Err(e) => {
            eprintln!("skipped: no PostgreSQL ({e}); start it with ./scripts/postgres.sh up");
            None
        }
    }
}

fn queue(schema: &Cleanup, lease: Duration) -> PgQueue {
    PgQueue::connect(&database_url(), &schema.0, lease, 3).unwrap()
}

fn sh(script: &str) -> ProcessSpec {
    ProcessSpec::new("sh").arg("-c").arg(script)
}

#[test]
fn concurrent_runners_never_claim_the_same_job() {
    let Some(s) = schema() else { return };
    let q = queue(&s, Duration::from_secs(30));
    for i in 0..400 {
        q.enqueue(&format!("job {i}"), &sh("true")).unwrap();
    }
    let claimed: Vec<i64> = thread::scope(|scope| {
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let s = &s;
                scope.spawn(move || {
                    let q = queue(s, Duration::from_secs(30));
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
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect()
    });
    assert_eq!(claimed.len(), 400);
    assert_eq!(
        claimed.iter().collect::<HashSet<_>>().len(),
        400,
        "a job was claimed twice"
    );
}

#[test]
fn an_expired_lease_is_recovered_and_a_live_one_is_not() {
    let Some(s) = schema() else { return };
    let runner = queue(&s, Duration::from_millis(800));
    let other = queue(&s, Duration::from_secs(30));
    let id = runner.enqueue("job", &sh("true")).unwrap();
    runner.claim(1).unwrap();

    assert_eq!(other.recover().unwrap(), 0, "lease still valid");
    thread::sleep(Duration::from_millis(1000));
    assert_eq!(other.recover().unwrap(), 1, "lease expired");
    let (state, attempts, error) = other.state_of(id).unwrap().unwrap();
    assert_eq!((state.as_str(), attempts), ("queued", 1));
    assert!(error.unwrap().contains("expired"));
}

#[test]
fn heartbeats_keep_a_lease_alive() {
    let Some(s) = schema() else { return };
    let runner = queue(&s, Duration::from_millis(600));
    let other = queue(&s, Duration::from_secs(30));
    let id = runner.enqueue("long job", &sh("true")).unwrap();
    runner.claim(1).unwrap();
    // 1.5 s in total, far past the 0.6 s lease, but renewed every 0.25 s.
    for _ in 0..6 {
        thread::sleep(Duration::from_millis(250));
        runner.heartbeat(&[id]).unwrap();
    }
    assert_eq!(other.recover().unwrap(), 0);
    assert!(runner.complete(id, None).unwrap());
}

#[test]
fn a_runner_that_lost_its_lease_cannot_complete_the_job() {
    let Some(s) = schema() else { return };
    let slow = queue(&s, Duration::from_millis(300));
    let fast = queue(&s, Duration::from_secs(30));
    let id = slow.enqueue("job", &sh("true")).unwrap();
    slow.claim(1).unwrap();

    // The slow runner stalls; its lease runs out and the job moves on.
    thread::sleep(Duration::from_millis(500));
    assert_eq!(fast.recover().unwrap(), 1);
    let taken = fast.claim(1).unwrap();
    assert_eq!((taken[0].id, taken[0].attempt), (id, 2));

    assert!(
        !slow.complete(id, None).unwrap(),
        "stale owner is fenced off"
    );
    assert!(fast.complete(id, None).unwrap());
    assert_eq!(fast.state_of(id).unwrap().unwrap().0, "done");
}

#[test]
fn two_runners_share_one_queue() {
    let Some(s) = schema() else { return };
    let q = queue(&s, Duration::from_secs(30));
    for i in 0..30 {
        q.enqueue(&format!("job {i}"), &sh("sleep 0.02")).unwrap();
    }
    q.enqueue("broken", &sh("exit 3")).unwrap();

    let stats: Vec<_> = thread::scope(|scope| {
        let handles: Vec<_> = (0..2)
            .map(|_| {
                let s = &s;
                scope.spawn(move || {
                    let q = queue(s, Duration::from_secs(30));
                    let mut pool = WorkerPool::new(3);
                    let stats = run_queue(&q, &mut pool, 4).unwrap();
                    pool.shutdown();
                    stats
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let succeeded: usize = stats.iter().map(|s| s.succeeded).sum();
    let failed: usize = stats.iter().map(|s| s.failed_attempts).sum();
    assert_eq!(succeeded, 30);
    assert_eq!(failed, 3, "broken job tried 3 times in total");
    assert!(
        stats.iter().all(|s| s.succeeded > 0),
        "both runners did work: {stats:?}"
    );
    assert_eq!(
        q.counts().unwrap(),
        [("done".to_string(), 30), ("failed".to_string(), 1)]
    );
}

#[test]
fn cancelling_works_across_runners() {
    use runtime::CancelOutcome;
    let Some(s) = schema() else { return };
    let runner = queue(&s, Duration::from_secs(30));
    let api = queue(&s, Duration::from_secs(30)); // e.g. another raed
    let queued = api.enqueue("queued", &sh("true")).unwrap();
    let running = api.enqueue("running", &sh("sleep 30")).unwrap();
    assert_eq!(api.queued().unwrap(), 2);
    assert_eq!(api.cancel(queued).unwrap(), CancelOutcome::Cancelled);
    assert_eq!(api.queued().unwrap(), 1);
    let claimed: Vec<i64> = runner.claim(10).unwrap().iter().map(|j| j.id).collect();
    assert_eq!(claimed, [running]);

    assert_eq!(api.cancel(running).unwrap(), CancelOutcome::Requested);
    assert!(
        api.cancel_requested(&[running]).unwrap().is_empty(),
        "only the owner is told"
    );
    assert_eq!(runner.cancel_requested(&[running]).unwrap(), [running]);
    assert!(
        runner
            .complete(running, Some("cancelled, killed by the runtime"))
            .unwrap()
    );
    assert_eq!(
        api.cancel(running).unwrap(),
        CancelOutcome::AlreadyFinished("cancelled".into())
    );
    assert_eq!(api.cancel(999).unwrap(), CancelOutcome::NotFound);
    assert_eq!(api.counts().unwrap(), [("cancelled".to_string(), 2)]);
}

#[test]
fn a_cancelled_job_whose_lease_expired_is_not_put_back() {
    use runtime::CancelOutcome;
    let Some(s) = schema() else { return };
    let dying = queue(&s, Duration::from_millis(300));
    let other = queue(&s, Duration::from_secs(30));
    let id = dying.enqueue("job", &sh("true")).unwrap();
    dying.claim(1).unwrap();
    assert_eq!(other.cancel(id).unwrap(), CancelOutcome::Requested);
    thread::sleep(Duration::from_millis(500));
    assert_eq!(other.recover().unwrap(), 1);
    assert_eq!(other.state_of(id).unwrap().unwrap().0, "cancelled");
}

#[test]
fn concurrent_submissions_with_one_key_create_one_job() {
    let Some(s) = schema() else { return };
    let results: Vec<runtime::Enqueued> = thread::scope(|scope| {
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let s = &s;
                scope.spawn(move || {
                    let q = queue(s, Duration::from_secs(30));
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
    let q = queue(&s, Duration::from_secs(30));
    assert_eq!(q.entries().unwrap().len(), 1);
    // A different key, and no key, still create jobs.
    assert!(
        q.enqueue_keyed("other", &sh("true"), Some("else"))
            .unwrap()
            .created
    );
    assert!(q.enqueue_keyed("plain", &sh("true"), None).unwrap().created);
    assert!(q.enqueue_keyed("plain", &sh("true"), None).unwrap().created);
    assert_eq!(q.entries().unwrap().len(), 4);
}

#[test]
fn a_delayed_job_is_not_claimed_before_its_time() {
    use runtime::EnqueueOptions;
    let Some(s) = schema() else { return };
    let q = queue(&s, Duration::from_secs(30));
    let delayed = EnqueueOptions {
        delay: Some(Duration::from_millis(400)),
        ..Default::default()
    };
    let later = q.enqueue_with("later", &sh("true"), delayed).unwrap().id;
    let now = q.enqueue("now", &sh("true")).unwrap();

    let first: Vec<i64> = q.claim(10).unwrap().iter().map(|j| j.id).collect();
    assert_eq!(first, [now]);
    let entry = q.entry(later).unwrap().unwrap();
    assert_eq!(entry.state, "queued");
    assert!(entry.run_after_ms.is_some());

    thread::sleep(Duration::from_millis(500));
    let second: Vec<i64> = q.claim(10).unwrap().iter().map(|j| j.id).collect();
    assert_eq!(second, [later]);
}

#[test]
fn a_failed_job_waits_before_its_retry() {
    use runtime::Backoff;
    let Some(s) = schema() else { return };
    // A first wait of 2.5..=5 s: a slow machine can't cross it by accident
    // (with 150..=300 ms, a loaded full-suite run once claimed the job
    // "before its time" because that much time had really passed).
    let backoff = Backoff::exponential(Duration::from_secs(5));
    let q = queue(&s, Duration::from_secs(30)).with_backoff(backoff);
    let id = q.enqueue("flaky", &sh("exit 1")).unwrap();
    q.claim(1).unwrap();
    assert!(q.complete(id, Some("boom")).unwrap());
    let entry = q.entry(id).unwrap().unwrap();
    assert_eq!(entry.state, "queued");
    assert!(entry.run_after_ms.is_some());
    assert!(q.claim(1).unwrap().is_empty(), "claimed before its time");
    // Let the time pass without waiting for it: move the start time back.
    let mut admin = postgres::Client::connect(&database_url(), postgres::NoTls).unwrap();
    admin
        .execute(
            &format!(
                "UPDATE {}.queue_jobs SET run_after = now() - interval '1 second' WHERE id = $1",
                s.0
            ),
            &[&id],
        )
        .unwrap();
    let again = q.claim(1).unwrap();
    assert_eq!((again[0].id, again[0].attempt), (id, 2));
}

#[test]
fn dependencies_order_jobs_and_failures_spread() {
    use runtime::EnqueueOptions;
    let Some(s) = schema() else { return };
    let q = PgQueue::connect(&database_url(), &s.0, Duration::from_secs(30), 1).unwrap();
    let after = |deps: &[i64]| -> Vec<i64> { deps.to_vec() };
    let a = q.enqueue("a", &sh("true")).unwrap();
    let deps_b = after(&[a]);
    let b = q
        .enqueue_with(
            "b after a",
            &sh("true"),
            EnqueueOptions {
                after: &deps_b,
                ..Default::default()
            },
        )
        .unwrap()
        .id;
    let f = q.enqueue("f", &sh("exit 1")).unwrap();
    let deps_g = after(&[f]);
    let g = q
        .enqueue_with(
            "g after f",
            &sh("true"),
            EnqueueOptions {
                after: &deps_g,
                ..Default::default()
            },
        )
        .unwrap()
        .id;

    let first: Vec<i64> = q.claim(10).unwrap().iter().map(|j| j.id).collect();
    assert_eq!(first, [a, f]);
    assert_eq!(q.entry(b).unwrap().unwrap().after, [a]);
    q.complete(a, None).unwrap();
    q.complete(f, Some("exit 1")).unwrap(); // max_attempts 1: f is failed

    let second: Vec<i64> = q.claim(10).unwrap().iter().map(|j| j.id).collect();
    assert_eq!(second, [b]);
    let g_now = q.entry(g).unwrap().unwrap();
    assert_eq!(g_now.state, "failed");
    assert_eq!(
        g_now.last_error.as_deref(),
        Some(format!("job {f} it depends on did not succeed").as_str())
    );
}

#[test]
fn only_the_owner_can_record_a_jobs_output() {
    let Some(s) = schema() else { return };
    let owner = queue(&s, Duration::from_secs(30));
    let other = queue(&s, Duration::from_secs(30));
    let id = owner.enqueue("a", &sh("true")).unwrap();
    owner.claim(1).unwrap();
    let out = runtime::JobOutput {
        stderr: "boom\n".into(),
        ran_ms: 7,
        cpu_ms: 3,
        max_rss_bytes: 4096,
        ..Default::default()
    };
    assert!(!other.record_output(id, &out).unwrap(), "not its job");
    assert!(owner.output(id).unwrap().is_none());
    assert!(owner.record_output(id, &out).unwrap());
    assert_eq!(other.output(id).unwrap(), Some(out));
}

#[test]
fn jobs_can_be_listed_by_state_and_page_by_page() {
    use runtime::ListFilter;
    let Some(s) = schema() else { return };
    let q = queue(&s, Duration::from_secs(30));
    let ids: Vec<i64> = (0..6)
        .map(|i| q.enqueue(&format!("job {i}"), &sh("true")).unwrap())
        .collect();
    let first = q.claim(1).unwrap();
    q.complete(first[0].id, None).unwrap();
    let page = |f: ListFilter| -> Vec<i64> { q.list(&f).unwrap().iter().map(|e| e.id).collect() };
    assert_eq!(
        page(ListFilter {
            state: Some("done".into()),
            ..Default::default()
        }),
        [ids[0]]
    );
    let newest = ListFilter {
        limit: Some(2),
        newest_first: true,
        ..Default::default()
    };
    assert_eq!(page(newest.clone()), [ids[5], ids[4]]);
    assert_eq!(
        page(ListFilter {
            after: Some(ids[4]),
            ..newest
        }),
        [ids[3], ids[2]]
    );
    assert_eq!(page(ListFilter::default()), ids);
}

#[test]
fn old_finished_jobs_are_deleted_but_not_those_a_waiting_job_needs() {
    use runtime::EnqueueOptions;
    let Some(s) = schema() else { return };
    let q = PgQueue::connect(&database_url(), &s.0, Duration::from_secs(30), 1).unwrap();
    let done = q.enqueue("done", &sh("true")).unwrap();
    let failed = q.enqueue("failed", &sh("exit 1")).unwrap();
    let deps = vec![failed];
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
    let claimed: Vec<i64> = q.claim(2).unwrap().iter().map(|j| j.id).collect();
    assert_eq!(claimed, [done, failed]);
    q.complete(done, None).unwrap();
    q.complete(failed, Some("exit 1")).unwrap();

    let ids = || -> Vec<i64> { q.entries().unwrap().iter().map(|e| e.id).collect() };
    assert_eq!(q.purge_finished(Duration::from_secs(3600)).unwrap(), 0);
    thread::sleep(Duration::from_millis(50));
    assert_eq!(q.purge_finished(Duration::from_millis(10)).unwrap(), 1);
    assert_eq!(ids(), [failed, waiting]);

    q.claim(1).unwrap(); // fails the waiting job
    thread::sleep(Duration::from_millis(50));
    assert_eq!(q.purge_finished(Duration::from_millis(10)).unwrap(), 2);
    assert!(ids().is_empty());
}

#[test]
fn higher_priorities_are_claimed_first() {
    use runtime::{EnqueueOptions, Priority};
    let Some(s) = schema() else { return };
    let q = queue(&s, Duration::from_secs(30));
    let with = |p| EnqueueOptions {
        priority: p,
        ..Default::default()
    };
    let normal = q.enqueue("normal", &sh("true")).unwrap();
    let low = q
        .enqueue_with("low", &sh("true"), with(Priority::Low))
        .unwrap()
        .id;
    let high = q
        .enqueue_with("high", &sh("true"), with(Priority::High))
        .unwrap()
        .id;
    let order: Vec<i64> = (0..3).map(|_| q.claim(1).unwrap()[0].id).collect();
    assert_eq!(order, [high, normal, low]);
    assert_eq!(q.entry(low).unwrap().unwrap().priority, Priority::Low);
}

#[test]
fn a_failed_or_cancelled_job_can_be_retried_as_a_new_job() {
    use runtime::RetryOutcome;
    let Some(s) = schema() else { return };
    let q = queue(&s, Duration::from_secs(30));
    let spec = sh("exit 3").arg("x");
    let cancelled = q.enqueue("never ran", &spec).unwrap();
    q.cancel(cancelled).unwrap();
    let RetryOutcome::Queued(new) = q.retry(cancelled).unwrap() else {
        panic!("a cancelled job is retryable")
    };
    let claimed = q.claim(5).unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(
        (claimed[0].id, claimed[0].name.as_str(), &claimed[0].spec),
        (new, "never ran", &spec)
    );
    assert_eq!(
        q.retry(new).unwrap(),
        RetryOutcome::NotRetryable("running".into())
    );
    assert!(q.complete(new, None).unwrap());
    assert_eq!(
        q.retry(new).unwrap(),
        RetryOutcome::NotRetryable("done".into())
    );
    assert_eq!(q.retry(999).unwrap(), RetryOutcome::NotFound);
}

#[test]
fn a_queue_reconnects_after_its_connection_is_cut() {
    let Some(s) = schema() else { return };
    let q = queue(&s, Duration::from_secs(30));
    let first = q.enqueue("before", &sh("true")).unwrap();
    let pid = q.backend_pid().unwrap();
    // What a PostgreSQL restart or a network cut does to the connection.
    let mut admin = postgres::Client::connect(&database_url(), postgres::NoTls).unwrap();
    admin
        .execute("SELECT pg_terminate_backend($1)", &[&pid])
        .unwrap();

    // The query that finds the dead connection may fail; the next one
    // reconnects (in the same schema) and works.
    let mut errors = 0;
    let second = loop {
        match q.enqueue("after", &sh("true")) {
            Ok(id) => break id,
            Err(_) if errors == 0 => errors += 1,
            Err(e) => panic!("still failing after reconnecting: {e}"),
        }
    };
    assert!(second > first);
    assert_ne!(q.backend_pid().unwrap(), pid, "a new connection");
    let claimed: Vec<i64> = q.claim(10).unwrap().iter().map(|j| j.id).collect();
    assert_eq!(claimed, [first, second], "same schema, same jobs");
}

#[test]
fn runners_racing_for_one_group_never_exceed_its_limit() {
    use std::sync::atomic::AtomicUsize;
    let Some(s) = schema() else { return };
    const LIMIT: usize = 2;
    let limits: runtime::GroupLimits = [("db".to_string(), LIMIT as u32)].into();
    let setup = queue(&s, Duration::from_secs(30));
    let options = runtime::EnqueueOptions {
        group: Some("db"),
        ..Default::default()
    };
    for i in 0..40 {
        setup
            .enqueue_with(&format!("dump {i}"), &sh("true"), options)
            .unwrap();
    }
    // 6 runners claim as fast as they can; each holds its job a moment, so
    // claims overlap. `running` counts jobs claimed and not yet completed.
    let running = AtomicUsize::new(0);
    let most = AtomicUsize::new(0);
    let done = AtomicUsize::new(0);
    thread::scope(|scope| {
        for _ in 0..6 {
            let q = queue(&s, Duration::from_secs(30)).with_groups(limits.clone());
            let (running, most, done) = (&running, &most, &done);
            scope.spawn(move || {
                while done.load(Ordering::SeqCst) < 40 {
                    let jobs = q.claim(3).unwrap();
                    if jobs.is_empty() {
                        thread::sleep(Duration::from_millis(1));
                        continue;
                    }
                    let now = running.fetch_add(jobs.len(), Ordering::SeqCst) + jobs.len();
                    most.fetch_max(now, Ordering::SeqCst);
                    thread::sleep(Duration::from_millis(5));
                    for job in &jobs {
                        // Count it as finished just before the queue does:
                        // counting after would let another runner's claim
                        // (allowed, the queue already freed the slot) show up
                        // here as one too many.
                        running.fetch_sub(1, Ordering::SeqCst);
                        q.complete(job.id, None).unwrap();
                        done.fetch_add(1, Ordering::SeqCst);
                    }
                }
            });
        }
    });
    assert_eq!(done.load(Ordering::SeqCst), 40);
    let most = most.load(Ordering::SeqCst);
    assert!(most <= LIMIT, "{most} jobs of the group ran at once");
    assert_eq!(most, LIMIT, "the limit was reached, so the test raced");
}

#[test]
fn a_repeated_retry_with_the_same_key_creates_one_job() {
    use runtime::RetryOutcome;
    let Some(s) = schema() else { return };
    let q = queue(&s, Duration::from_secs(30));
    let old = q.enqueue("never ran", &sh("true")).unwrap();
    q.cancel(old).unwrap();
    let RetryOutcome::Queued(new) = q.retry_keyed(old, Some("retry-17")).unwrap() else {
        panic!("first retry creates a job")
    };
    assert_eq!(
        q.retry_keyed(old, Some("retry-17")).unwrap(),
        RetryOutcome::Existing(new)
    );
    assert_eq!(q.queued().unwrap(), 1);
}

#[test]
fn a_schedule_is_due_once_per_time_on_the_database_clock() {
    let Some(s) = schema() else { return };
    let q = queue(&s, Duration::from_secs(30));
    // No anchor: it starts now, on the database's clock, so it is due at once.
    let sched = q
        .add_schedule("backup", "{}", Duration::from_secs(3600), None)
        .unwrap();
    let due = q.due_schedules().unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(
        due[0].1, sched.anchor_ms,
        "the first run is due at the anchor"
    );
    // Two runners record the same run: exactly one wins.
    let other = queue(&s, Duration::from_secs(30));
    let won = [
        q.advance_schedule(sched.id, due[0].1).unwrap(),
        other.advance_schedule(sched.id, due[0].1).unwrap(),
    ];
    assert_eq!(won, [true, false]);
    assert!(q.due_schedules().unwrap().is_empty());
    assert!(q.delete_schedule(sched.id).unwrap());
}

#[test]
fn claim_fitting_takes_only_accepted_jobs() {
    let Some(s) = schema() else { return };
    let q = queue(&s, Duration::from_secs(30));
    for name in ["a", "b", "a", "c"] {
        q.enqueue(name, &sh("true")).unwrap();
    }
    let mut waited_ok = true;
    let mut accept_a = |c: &runtime::store::queue::Candidate| {
        waited_ok &= c.waited < Duration::from_secs(60);
        c.name == "a"
    };
    let claimed: Vec<String> = q
        .claim_fitting(10, &mut accept_a)
        .unwrap()
        .into_iter()
        .map(|j| j.name)
        .collect();
    assert_eq!(claimed, ["a", "a"]);
    assert!(waited_ok, "waiting times are plausible");
    assert_eq!(q.queued().unwrap(), 2);
}

#[test]
fn a_late_success_counts_if_nobody_took_the_job_over() {
    let Some(s) = schema() else { return };
    let url = database_url();
    let lease = Duration::from_millis(300);
    // max_attempts 1 (for both, as raeds sharing a queue share settings):
    // one lost lease ends the job as failed.
    let slow = PgQueue::connect(&url, &s.0, lease, 1).unwrap();
    let other = PgQueue::connect(&url, &s.0, Duration::from_secs(30), 1).unwrap();

    // 1. Lost its lease, nobody claimed the job since: its success counts,
    //    even though recovery had already marked the job failed.
    let a = slow.enqueue("frozen once", &sh("true")).unwrap();
    slow.claim(1).unwrap();
    thread::sleep(Duration::from_millis(450));
    assert_eq!(other.recover().unwrap(), 1);
    assert_eq!(other.state_of(a).unwrap().unwrap().0, "failed");
    assert!(
        slow.complete(a, None).unwrap(),
        "the work is done: accept it"
    );
    assert_eq!(other.state_of(a).unwrap().unwrap().0, "done");

    // 2. A late failure is not accepted: the job stays as recovery left it.
    let b = slow.enqueue("fails late", &sh("true")).unwrap();
    slow.claim(1).unwrap();
    thread::sleep(Duration::from_millis(450));
    other.recover().unwrap();
    assert!(!slow.complete(b, Some("exited with code 1")).unwrap());
    assert_eq!(other.state_of(b).unwrap().unwrap().0, "failed");
    assert!(
        other
            .state_of(b)
            .unwrap()
            .unwrap()
            .2
            .unwrap()
            .contains("expired")
    );

    // 3. Another runner claimed it since: fencing holds, the late success
    //    is refused and the new owner's result stands.
    let retrying = PgQueue::connect(&url, &s.0, lease, 3).unwrap();
    let takes_over = queue(&s, Duration::from_secs(30)); // 3 attempts
    let c = retrying.enqueue("taken over", &sh("true")).unwrap();
    retrying.claim(1).unwrap();
    thread::sleep(Duration::from_millis(450));
    takes_over.recover().unwrap();
    assert_eq!(takes_over.claim(5).unwrap()[0].id, c);
    assert!(!retrying.complete(c, None).unwrap(), "fenced off");
    assert_eq!(other.state_of(c).unwrap().unwrap().0, "running");
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Runner {
    Live,
    Frozen,
}

#[derive(Debug, Clone)]
struct PgModelJob {
    state: &'static str,
    attempts: u32,
    cancel_requested: bool,
    owner: Option<Runner>,
    /// The runner whose lease ran out last, while nothing has happened to
    /// the job since (its "lease of ... expired" error still stands).
    lost_by: Option<Runner>,
}

fn pg_queued_job() -> PgModelJob {
    PgModelJob {
        state: "queued",
        attempts: 0,
        cancel_requested: false,
        owner: None,
        lost_by: None,
    }
}

/// Like the SQLite model test, on PostgreSQL, where a lost runner is one
/// whose lease ran out (a "frozen" handle with a 40 ms lease) and can come
/// back: its late success counts only if nobody took the job over.
#[test]
fn random_histories_match_a_simple_model() {
    use runtime::memory::trace::SplitMix64;
    use runtime::{CancelOutcome, RetryOutcome};
    use std::collections::BTreeMap;
    // 10 histories in the normal suite (each waits on leases: ~0.6 s);
    // MODEL_SEEDS=60 passed, and caught both planted late-success bugs
    // (~/rae/history/pg_model_mutants.sh).
    let seeds: u64 = std::env::var("MODEL_SEEDS").map_or(10, |s| s.parse().unwrap());
    for seed in 0..seeds {
        let Some(s) = schema() else { return };
        let mut rng = SplitMix64::new(seed);
        let max_attempts = 1 + rng.below(3) as u32;
        let url = database_url();
        let live = PgQueue::connect(&url, &s.0, Duration::from_secs(30), max_attempts).unwrap();
        let frozen = PgQueue::connect(&url, &s.0, Duration::from_millis(40), max_attempts).unwrap();
        let handle = |r: Runner| if r == Runner::Live { &live } else { &frozen };
        let mut model: BTreeMap<i64, PgModelJob> = BTreeMap::new();
        let mut steps: Vec<String> = Vec::new();
        let pick = |rng: &mut SplitMix64, model: &BTreeMap<i64, PgModelJob>| -> i64 {
            if model.is_empty() || rng.below(10) == 0 {
                return 999_999;
            }
            *model
                .keys()
                .nth(rng.below(model.len() as u64) as usize)
                .unwrap()
        };
        for _ in 0..40 {
            let op = rng.below(8);
            let who = if rng.below(2) == 0 {
                Runner::Live
            } else {
                Runner::Frozen
            };
            let step = match op {
                0 | 1 => {
                    let id = live.enqueue("job", &sh("true")).unwrap();
                    model.insert(id, pg_queued_job());
                    format!("submit -> {id}")
                }
                2 | 3 => {
                    let k = 1 + rng.below(3) as usize;
                    let got: Vec<i64> =
                        handle(who).claim(k).unwrap().iter().map(|j| j.id).collect();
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
                        m.owner = Some(who);
                        m.lost_by = None;
                    }
                    format!("claim {k} as {who:?} -> {got:?}")
                }
                4 => {
                    let id = pick(&mut rng, &model);
                    let success = rng.below(2) == 0;
                    let error = (!success).then_some("exited with code 1");
                    let accepted = handle(who).complete(id, error).unwrap();
                    let expected = match model.get_mut(&id) {
                        Some(m) if m.owner == Some(who) => {
                            m.owner = None;
                            m.lost_by = None;
                            m.state = if success {
                                "done"
                            } else if m.cancel_requested {
                                "cancelled"
                            } else if m.attempts >= max_attempts {
                                "failed"
                            } else {
                                "queued"
                            };
                            true
                        }
                        // A late success from the runner that lost it, with
                        // nobody having taken it over since.
                        Some(m)
                            if success
                                && m.owner.is_none()
                                && m.lost_by == Some(who)
                                && matches!(m.state, "queued" | "failed")
                                && !m.cancel_requested =>
                        {
                            m.state = "done";
                            m.lost_by = None;
                            true
                        }
                        _ => false,
                    };
                    assert_eq!(
                        accepted,
                        expected,
                        "seed {seed}: complete {id} by {who:?} success={success}\n{}",
                        steps.join("\n")
                    );
                    format!("complete {id} by {who:?} success={success} -> {accepted}")
                }
                5 => {
                    let id = pick(&mut rng, &model);
                    let outcome = live.cancel(id).unwrap();
                    let expected = match model.get_mut(&id) {
                        None => CancelOutcome::NotFound,
                        Some(m) if m.state == "queued" => {
                            m.state = "cancelled";
                            m.cancel_requested = true;
                            m.lost_by = None;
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
                    // Past the frozen runner's lease: its jobs are lost.
                    std::thread::sleep(Duration::from_millis(60));
                    let n = live.recover().unwrap();
                    let mut expected = 0;
                    for m in model
                        .values_mut()
                        .filter(|m| m.owner == Some(Runner::Frozen))
                    {
                        expected += 1;
                        m.owner = None;
                        m.lost_by = Some(Runner::Frozen);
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
                    let outcome = live.retry(id).unwrap();
                    match (model.get(&id).map(|m| m.state), &outcome) {
                        (Some("failed" | "cancelled"), RetryOutcome::Queued(new)) => {
                            model.insert(*new, pg_queued_job());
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
            let real: Vec<(i64, String, u32)> = live
                .list(&Default::default())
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
