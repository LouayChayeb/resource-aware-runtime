use std::process::Command;
use std::time::Duration;

use runtime::{ExitKind, Outcome, ProcessLimits, Requirements, WorkerPool, run_process};

const MIB: u64 = 1 << 20;

/// The `hog` test program, built by cargo for integration tests.
fn hog(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_hog"));
    command.args(args);
    command
}

fn sh(script: &str) -> Command {
    let mut command = Command::new("sh");
    command.args(["-c", script]);
    command
}

#[test]
fn exit_code_and_output_are_captured() {
    let r = run_process(
        sh("echo out; echo err >&2; exit 3"),
        ProcessLimits::default(),
    );
    assert_eq!(r.exit, ExitKind::Exited(3));
    assert_eq!(r.stdout, "out\n");
    assert_eq!(r.stderr, "err\n");
}

#[test]
fn a_missing_program_fails_to_start() {
    let r = run_process(Command::new("/no/such/program"), ProcessLimits::default());
    assert!(matches!(r.exit, ExitKind::FailedToStart(_)), "{:?}", r.exit);
}

#[test]
fn the_wall_clock_timeout_kills_the_process() {
    let limits = ProcessLimits {
        wall_timeout: Some(Duration::from_millis(200)),
        ..Default::default()
    };
    let r = run_process(hog(&["--sleep-ms", "10000"]), limits);
    assert_eq!(r.exit, ExitKind::TimedOut);
    assert!(r.wall < Duration::from_secs(2), "{:?}", r.wall);
}

#[test]
fn the_memory_limit_stops_a_big_allocation() {
    let r = run_process(hog(&["--mem", "50"]), ProcessLimits::default());
    assert!(r.succeeded(), "{}", r.describe());
    assert!(r.max_rss >= 50 * MIB, "max_rss {}", r.max_rss);

    let limits = ProcessLimits {
        memory: Some(100 * MIB),
        ..Default::default()
    };
    let r = run_process(hog(&["--mem", "300"]), limits);
    // Rust aborts when an allocation fails.
    assert_eq!(
        r.exit,
        ExitKind::Signaled(libc::SIGABRT, "SIGABRT"),
        "{}",
        r.stderr
    );
    assert!(r.stderr.contains("memory allocation"), "{}", r.stderr);
}

#[test]
fn the_cpu_limit_stops_a_busy_loop() {
    let limits = ProcessLimits {
        cpu_seconds: Some(1),
        ..Default::default()
    };
    let r = run_process(hog(&["--spin-ms", "10000"]), limits);
    assert_eq!(r.exit, ExitKind::Signaled(libc::SIGXCPU, "SIGXCPU"));
    assert!(r.wall < Duration::from_secs(4), "{:?}", r.wall);
    assert!(r.user_cpu >= Duration::from_millis(900), "{:?}", r.user_cpu);
}

#[test]
fn sleeping_uses_no_cpu() {
    let r = run_process(hog(&["--sleep-ms", "300"]), ProcessLimits::default());
    assert!(r.wall >= Duration::from_millis(300));
    assert!(r.user_cpu + r.system_cpu < Duration::from_millis(50));
}

#[test]
fn process_jobs_run_through_the_pool() {
    let mut pool = WorkerPool::new(2);
    let none = Requirements::default();
    let limits = ProcessLimits::default();
    pool.submit_process("ok", none, hog(&["--sleep-ms", "50"]), limits)
        .unwrap();
    pool.submit_process("fails", none, sh("exit 7"), limits)
        .unwrap();
    pool.submit("thread job", || {});
    let reports = pool.shutdown();

    assert_eq!(reports[0].outcome, Outcome::Completed);
    assert!(
        reports[0]
            .process
            .as_ref()
            .unwrap()
            .stdout
            .contains("slept")
    );
    assert_eq!(
        reports[1].outcome,
        Outcome::Failed("exited with code 7".into())
    );
    assert!(reports[2].process.is_none());
}

#[test]
fn cancelling_kills_a_running_process() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let cancel = AtomicBool::new(false);
    let r = std::thread::scope(|s| {
        let job = s.spawn(|| {
            runtime::run_process_cancellable(
                hog(&["--sleep-ms", "10000"]),
                ProcessLimits::default(),
                &cancel,
            )
        });
        std::thread::sleep(Duration::from_millis(200));
        cancel.store(true, Ordering::SeqCst);
        job.join().unwrap()
    });
    assert_eq!(r.exit, ExitKind::Cancelled);
    assert!(r.wall < Duration::from_secs(2), "{:?}", r.wall);
}

#[test]
fn a_process_cancelled_before_it_starts_never_runs() {
    use std::sync::atomic::AtomicBool;
    let marker = std::env::temp_dir().join(format!("rae-never-{}", std::process::id()));
    let _ = std::fs::remove_file(&marker);
    let r = runtime::run_process_cancellable(
        sh(&format!("touch {}", marker.display())),
        ProcessLimits::default(),
        &AtomicBool::new(true),
    );
    assert_eq!(r.exit, ExitKind::Cancelled);
    assert!(!marker.exists(), "the program ran anyway");
}

#[test]
fn the_pool_cancels_running_and_queued_process_jobs() {
    let mut pool = WorkerPool::new(1);
    let req = Requirements::default;
    let running = pool
        .submit_process(
            "long",
            req(),
            hog(&["--sleep-ms", "10000"]),
            ProcessLimits::default(),
        )
        .unwrap();
    let queued = pool
        .submit_process("waiting", req(), sh("true"), ProcessLimits::default())
        .unwrap();
    let thread_job = pool.submit("thread job", || {});
    std::thread::sleep(Duration::from_millis(200));
    assert!(pool.cancel(running));
    assert!(pool.cancel(queued));
    assert!(!pool.cancel(thread_job), "thread jobs can not be cancelled");
    assert!(!pool.cancel(12345), "no such job");

    let reports = pool.shutdown();
    for id in [running, queued] {
        let r = reports.iter().find(|r| r.id == id).unwrap();
        assert_eq!(r.process.as_ref().unwrap().exit, ExitKind::Cancelled);
        assert!(matches!(r.outcome, Outcome::Failed(_)));
    }
    assert!(
        reports[0].ran < Duration::from_secs(2),
        "{:?}",
        reports[0].ran
    );
}
