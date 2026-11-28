//! Running a job as a separate process, with limits the kernel enforces.
//!
//! A thread job shares the runtime's memory, so a job that uses too much can
//! only be reported, never stopped. A child process has its own memory, and
//! the kernel can enforce limits on it:
//!
//! - memory: `RLIMIT_AS` caps the child's virtual address space. Allocations
//!   past it fail inside the child (a Rust program aborts, Python raises
//!   `MemoryError`).
//! - CPU time: `RLIMIT_CPU`. The kernel sends `SIGXCPU` when it is used up,
//!   and `SIGKILL` one second later if the program keeps going.
//! - wall time: the runtime itself kills the child with `SIGKILL`.
//! - cancellation: the same kill, when someone asks for it
//!   (`run_process_cancellable`).
//! - cgroup limits (see `cgroup.rs`): real RAM, CPU share and process count,
//!   for the child and everything it starts.
//!
//! The limits are applied in the child between `fork` and `exec` (`pre_exec`).

use std::cell::RefCell;
use std::io::Read;
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use crate::isolation::cgroup::{self, CgroupLimits, CgroupStats, JobCgroup};

/// Bytes of stdout/stderr kept per stream. The rest is read and dropped.
pub const OUTPUT_LIMIT: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProcessLimits {
    /// Virtual address space, in bytes (`RLIMIT_AS`).
    pub memory: Option<u64>,
    /// CPU time, in whole seconds (`RLIMIT_CPU`).
    pub cpu_seconds: Option<u64>,
    /// Real time before the runtime kills the process.
    pub wall_timeout: Option<Duration>,
    /// Limits enforced through a cgroup created for this job.
    pub cgroup: CgroupLimits,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExitKind {
    /// Exited normally with this code.
    Exited(i32),
    /// Killed by a signal (number and name), e.g. 24 SIGXCPU, 6 SIGABRT.
    Signaled(i32, &'static str),
    /// Killed by the kernel's OOM killer for going over its cgroup memory limit.
    OutOfMemory,
    /// Ran past `wall_timeout`; the runtime killed it.
    TimedOut,
    /// Someone asked to cancel the job; the runtime killed it (or never
    /// started it).
    Cancelled,
    /// Could not be started, e.g. the program doesn't exist.
    FailedToStart(String),
}

#[derive(Debug, Clone)]
pub struct ProcessReport {
    pub exit: ExitKind,
    pub wall: Duration,
    /// CPU time the child spent in its own code...
    pub user_cpu: Duration,
    /// ...and in the kernel on its behalf.
    pub system_cpu: Duration,
    /// Most RAM the child held at once (resident set size).
    pub max_rss: u64,
    pub stdout: String,
    pub stderr: String,
    /// The job's cgroup counters, if it ran in one.
    pub cgroup: Option<CgroupStats>,
}

impl ProcessReport {
    pub fn succeeded(&self) -> bool {
        self.exit == ExitKind::Exited(0)
    }

    /// One line describing how the process ended.
    pub fn describe(&self) -> String {
        match &self.exit {
            ExitKind::Exited(code) => format!("exited with code {code}"),
            ExitKind::Signaled(n, name) => format!("killed by signal {n} ({name})"),
            ExitKind::OutOfMemory => "killed by the OOM killer (cgroup memory limit)".to_string(),
            ExitKind::TimedOut => "timed out, killed by the runtime".to_string(),
            ExitKind::Cancelled => "cancelled, killed by the runtime".to_string(),
            ExitKind::FailedToStart(e) => format!("failed to start: {e}"),
        }
    }

    fn failed_to_start(reason: String, start: Instant) -> Self {
        Self::not_run(ExitKind::FailedToStart(reason), start)
    }

    fn not_run(exit: ExitKind, start: Instant) -> Self {
        ProcessReport {
            exit,
            wall: start.elapsed(),
            user_cpu: Duration::ZERO,
            system_cpu: Duration::ZERO,
            max_rss: 0,
            stdout: String::new(),
            stderr: String::new(),
            cgroup: None,
        }
    }
}

fn signal_name(signal: i32) -> &'static str {
    match signal {
        libc::SIGABRT => "SIGABRT",
        libc::SIGKILL => "SIGKILL",
        libc::SIGSEGV => "SIGSEGV",
        libc::SIGTERM => "SIGTERM",
        libc::SIGXCPU => "SIGXCPU",
        _ => "other",
    }
}

fn timeval(tv: libc::timeval) -> Duration {
    Duration::new(tv.tv_sec as u64, tv.tv_usec as u32 * 1000)
}

/// Reads a pipe to the end on its own thread, keeping the first
/// `OUTPUT_LIMIT` bytes. Reading must not wait for the child to exit: a child
/// that fills the pipe would block forever.
fn drain<R: Read + Send + 'static>(pipe: Option<R>) -> thread::JoinHandle<String> {
    thread::spawn(move || {
        let Some(mut pipe) = pipe else {
            return String::new();
        };
        let mut kept = Vec::new();
        let mut buf = [0u8; 8192];
        while let Ok(n) = pipe.read(&mut buf) {
            if n == 0 {
                break;
            }
            let room = OUTPUT_LIMIT.saturating_sub(kept.len());
            kept.extend_from_slice(&buf[..n.min(room)]);
        }
        String::from_utf8_lossy(&kept).into_owned()
    })
}

/// Runs `command` under `limits` and waits for it. Never panics because of
/// the child: every way it can end is in the report.
pub fn run_process(command: Command, limits: ProcessLimits) -> ProcessReport {
    static NEVER: AtomicBool = AtomicBool::new(false);
    run_process_cancellable(command, limits, &NEVER)
}

/// Like `run_process`, but also kills the child as soon as `cancel` becomes
/// true (checked every few milliseconds while it runs). If `cancel` is
/// already true, the child is never started. Either way the exit is
/// `ExitKind::Cancelled`.
pub fn run_process_cancellable(
    mut command: Command,
    limits: ProcessLimits,
    cancel: &AtomicBool,
) -> ProcessReport {
    let start = Instant::now();
    if cancel.load(Ordering::SeqCst) {
        return ProcessReport::not_run(ExitKind::Cancelled, start);
    }
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    // A cgroup for this job, if it has cgroup limits.
    let job_cgroup: Option<JobCgroup> = if limits.cgroup.is_empty() {
        None
    } else {
        let created = cgroup::available().and_then(|cg| cg.create_job(&limits.cgroup));
        match created {
            Ok(job) => Some(job),
            Err(e) => return ProcessReport::failed_to_start(format!("cgroups: {e}"), start),
        }
    };

    let procs = job_cgroup.as_ref().map(JobCgroup::procs_path);
    let (memory, cpu) = (limits.memory, limits.cpu_seconds);
    let parent = std::process::id() as libc::pid_t;
    // SAFETY: the closure runs in the child between fork and exec, where only
    // async-signal-safe calls are allowed. It uses prctl, getppid, _exit,
    // open/write/close and setrlimit, and does not allocate.
    unsafe {
        command.pre_exec(move || {
            // If the runtime dies (kill -9, crash), the job dies with it.
            // Otherwise it would run on as an orphan while another runner,
            // once the lease expires, runs the job again: two copies, and a
            // concurrency group over its limit (found by examples/chaos.rs).
            if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            // The parent may have died before the line above: then nobody
            // will send the signal, so stop now.
            if libc::getppid() != parent {
                libc::_exit(1);
            }
            // Join the cgroup first, so everything after counts against it.
            if let Some(procs) = &procs {
                cgroup::enter_from_child(procs)?;
            }
            if let Some(bytes) = memory {
                set_limit(libc::RLIMIT_AS, bytes, bytes)?;
            }
            if let Some(seconds) = cpu {
                // Soft limit: SIGXCPU at `seconds`. Hard limit one second
                // later: SIGKILL if the program ignores SIGXCPU. (With both
                // equal, the kernel goes straight to SIGKILL.)
                set_limit(libc::RLIMIT_CPU, seconds, seconds + 1)?;
            }
            Ok(())
        });
    }

    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(e) => {
            if let Some(job) = &job_cgroup {
                job.remove();
            }
            return ProcessReport::failed_to_start(e.to_string(), start);
        }
    };
    let stdout = drain(child.stdout.take());
    let stderr = drain(child.stderr.take());
    let pid = child.id() as libc::pid_t;

    // Wait with wait4 rather than Child::wait: it also returns the child's
    // resource usage. Poll so the wall-clock timeout can be checked.
    let mut status = 0;
    // SAFETY: rusage is plain data; zeroed is a valid value.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // Why the runtime killed the child, if it did.
    let mut killed: Option<ExitKind> = None;
    loop {
        // SAFETY: `pid` is our own child; status and usage are valid out-pointers.
        let done = unsafe { libc::wait4(pid, &mut status, libc::WNOHANG, &mut usage) };
        if done == pid {
            break;
        }
        if cancel.load(Ordering::SeqCst) {
            killed = Some(ExitKind::Cancelled);
        } else if limits.wall_timeout.is_some_and(|t| start.elapsed() >= t) {
            killed = Some(ExitKind::TimedOut);
        }
        if killed.is_some() {
            match &job_cgroup {
                // Kills the child and everything it started.
                Some(job) => job.kill_all(),
                // SAFETY: our child, not yet reaped, so the pid can't have
                // been reused. Processes it started keep running.
                None => unsafe {
                    libc::kill(pid, libc::SIGKILL);
                },
            }
            // SAFETY: as above.
            unsafe { libc::wait4(pid, &mut status, 0, &mut usage) };
            break;
        }
        thread::sleep(Duration::from_millis(2));
    }
    let wall = start.elapsed();
    // The process is reaped by wait4 above; `child` must not wait again.
    drop(child);

    let cgroup_stats = job_cgroup.as_ref().map(|job| {
        let mut stats = job.stats();
        stats.cleaned_up = job.remove();
        stats
    });

    let exit = if let Some(kind) = killed {
        kind
    } else if libc::WIFEXITED(status) {
        ExitKind::Exited(libc::WEXITSTATUS(status))
    } else {
        let signal = libc::WTERMSIG(status);
        let oom = cgroup_stats.as_ref().is_some_and(|s| s.oom_kills > 0);
        if signal == libc::SIGKILL && oom {
            ExitKind::OutOfMemory
        } else {
            ExitKind::Signaled(signal, signal_name(signal))
        }
    };

    ProcessReport {
        exit,
        wall,
        user_cpu: timeval(usage.ru_utime),
        system_cpu: timeval(usage.ru_stime),
        // Linux reports ru_maxrss in KiB.
        max_rss: usage.ru_maxrss as u64 * 1024,
        stdout: stdout.join().unwrap_or_default(),
        stderr: stderr.join().unwrap_or_default(),
        cgroup: cgroup_stats,
    }
}

fn set_limit(resource: libc::__rlimit_resource_t, soft: u64, hard: u64) -> std::io::Result<()> {
    let limit = libc::rlimit {
        rlim_cur: soft,
        rlim_max: hard,
    };
    // SAFETY: plain system call with a valid pointer.
    if unsafe { libc::setrlimit(resource, &limit) } == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

thread_local! {
    /// The process report of the job that just ran on this thread, if it ran
    /// a process. The pool picks it up after every job.
    static LAST_REPORT: RefCell<Option<ProcessReport>> = const { RefCell::new(None) };
}

pub(crate) fn record(report: ProcessReport) {
    LAST_REPORT.with(|slot| *slot.borrow_mut() = Some(report));
}

pub(crate) fn take_last_report() -> Option<ProcessReport> {
    LAST_REPORT.with(|slot| slot.borrow_mut().take())
}
