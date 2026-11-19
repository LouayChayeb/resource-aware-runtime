//! Per-job cgroups (Linux control groups, version 2).
//!
//! `setrlimit` limits address space, which isn't RAM: a program that reserves
//! 1 GiB but touches 50 MiB is refused even though it fits. A cgroup limits
//! what the kernel actually charges: resident memory, CPU share, and number
//! of processes, for the job *and every process it starts*. It also keeps
//! counters (peak memory, OOM kills, CPU throttling) and can kill the whole
//! group at once.
//!
//! An unprivileged user may only manage a cgroup subtree that systemd has
//! delegated to them. Start the runtime with:
//!
//! ```text
//! systemd-run --user --scope -p Delegate=yes <command>
//! ```
//!
//! On first use the runtime prepares that subtree:
//!
//! ```text
//! <delegated scope>/
//!     rae-procs/        every process that was in the scope (the runtime too)
//!     rae-jobs/
//!         job-<pid>-<n>/  one per process job, with its limits
//! ```
//!
//! The extra `rae-procs` level exists because of the cgroup v2 "no internal
//! processes" rule: a cgroup that hands controllers to its children must not
//! contain processes itself.

use std::ffi::{CStr, CString};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

const CGROUP_ROOT: &str = "/sys/fs/cgroup";
const LEAF: &str = "rae-procs";
const JOBS: &str = "rae-jobs";
const CONTROLLERS: &str = "+memory +cpu +pids";

pub const HOW_TO_ENABLE: &str = "start the runtime inside a delegated cgroup: systemd-run --user --scope -p Delegate=yes <command>";

/// Limits enforced by a job's cgroup. All `None` means no cgroup is created.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CgroupLimits {
    /// Resident memory in bytes (`memory.max`). Swap is disabled for the
    /// job, so going over means the kernel's OOM killer ends it.
    pub memory_max: Option<u64>,
    /// CPU share in percent of one core (`cpu.max`): 50 = half a core,
    /// 200 = two cores. The job is throttled, not killed.
    pub cpu_percent: Option<u32>,
    /// Most processes and threads at once (`pids.max`).
    pub max_pids: Option<u64>,
}

impl CgroupLimits {
    pub fn is_empty(&self) -> bool {
        *self == CgroupLimits::default()
    }
}

/// Counters the kernel kept for one job's cgroup.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CgroupStats {
    pub memory_peak: u64,
    pub oom_kills: u64,
    pub cpu_usage: Duration,
    /// 100 ms periods in which the job hit its CPU limit and had to wait.
    pub throttled_periods: u64,
    pub throttled: Duration,
    pub pids_peak: u64,
    /// Whether the cgroup was emptied and removed afterwards.
    pub cleaned_up: bool,
}

pub struct Cgroups {
    jobs: PathBuf,
}

static CGROUPS: OnceLock<Result<Cgroups, String>> = OnceLock::new();
static NEXT_JOB: AtomicU64 = AtomicU64::new(0);

/// The runtime's cgroup tree, set up on first call, or why it can't be used.
pub fn available() -> Result<&'static Cgroups, String> {
    CGROUPS.get_or_init(setup).as_ref().map_err(Clone::clone)
}

fn writable(path: &Path) -> bool {
    let Ok(c) = CString::new(path.as_os_str().as_encoded_bytes()) else {
        return false;
    };
    // SAFETY: valid NUL-terminated path.
    unsafe { libc::access(c.as_ptr(), libc::W_OK) == 0 }
}

fn mkdir(path: &Path) -> Result<(), String> {
    match fs::create_dir(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        Err(e) => Err(format!("creating {}: {e}", path.display())),
    }
}

fn write(path: &Path, value: &str) -> Result<(), String> {
    fs::write(path, value).map_err(|e| format!("writing {value:?} to {}: {e}", path.display()))
}

fn setup() -> Result<Cgroups, String> {
    let own =
        fs::read_to_string("/proc/self/cgroup").map_err(|e| format!("/proc/self/cgroup: {e}"))?;
    let relative = own
        .lines()
        .find_map(|l| l.strip_prefix("0::"))
        .ok_or("cgroup v2 is not mounted")?
        .trim()
        .trim_start_matches('/');
    let mut root = Path::new(CGROUP_ROOT).join(relative);
    // A runtime started from a process that already ran this setup lands in
    // the leaf; the delegated scope is its parent.
    if root.file_name().is_some_and(|n| n == LEAF) {
        root.pop();
    }
    if !writable(&root.join("cgroup.subtree_control")) {
        return Err(format!(
            "{} is not delegated to this user; {HOW_TO_ENABLE}",
            root.display()
        ));
    }

    // Move every process of the scope (the runtime, and e.g. cargo) into the
    // leaf, so the scope itself is empty and may enable controllers.
    let leaf = root.join(LEAF);
    mkdir(&leaf)?;
    let procs = fs::read_to_string(root.join("cgroup.procs")).map_err(|e| e.to_string())?;
    for pid in procs.lines() {
        // A process may exit meanwhile; that's fine.
        let _ = fs::write(leaf.join("cgroup.procs"), pid);
    }
    write(&root.join("cgroup.subtree_control"), CONTROLLERS)?;

    let jobs = root.join(JOBS);
    mkdir(&jobs)?;
    write(&jobs.join("cgroup.subtree_control"), CONTROLLERS)?;
    Ok(Cgroups { jobs })
}

impl Cgroups {
    /// A new, empty cgroup with `limits` applied.
    pub fn create_job(&self, limits: &CgroupLimits) -> Result<JobCgroup, String> {
        let name = format!(
            "job-{}-{}",
            std::process::id(),
            NEXT_JOB.fetch_add(1, Ordering::Relaxed)
        );
        let path = self.jobs.join(name);
        fs::create_dir(&path).map_err(|e| format!("creating {}: {e}", path.display()))?;
        let job = JobCgroup {
            procs: CString::new(path.join("cgroup.procs").as_os_str().as_encoded_bytes())
                .expect("cgroup path has no NUL bytes"),
            path,
        };

        let apply = || -> Result<(), String> {
            if let Some(bytes) = limits.memory_max {
                write(&job.path.join("memory.max"), &bytes.to_string())?;
                // Without swap the limit is a hard RAM limit. Ignore failure:
                // the file is missing when the system has no swap accounting.
                let _ = fs::write(job.path.join("memory.swap.max"), "0");
            }
            if let Some(percent) = limits.cpu_percent {
                // "<quota> <period>" in microseconds: run at most `quota` of
                // every 100 ms.
                let quota = (percent as u64 * 1000).max(1000);
                write(&job.path.join("cpu.max"), &format!("{quota} 100000"))?;
            }
            if let Some(n) = limits.max_pids {
                write(&job.path.join("pids.max"), &n.to_string())?;
            }
            Ok(())
        };
        if let Err(e) = apply() {
            job.remove();
            return Err(e);
        }
        Ok(job)
    }
}

/// One job's cgroup. Call `remove` when the job's process has been reaped.
pub struct JobCgroup {
    path: PathBuf,
    procs: CString,
}

impl JobCgroup {
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Path of `cgroup.procs`, for `enter_from_child`.
    pub(crate) fn procs_path(&self) -> CString {
        self.procs.clone()
    }

    /// Kills every process in the group at once (`cgroup.kill`), including
    /// anything the job started itself.
    pub fn kill_all(&self) {
        let _ = fs::write(self.path.join("cgroup.kill"), "1");
    }

    fn read_number(&self, file: &str) -> u64 {
        fs::read_to_string(self.path.join(file))
            .ok()
            .and_then(|s| s.trim().parse().ok())
            .unwrap_or(0)
    }

    /// One value from a "key value" file such as `cpu.stat`.
    fn read_key(&self, file: &str, key: &str) -> u64 {
        fs::read_to_string(self.path.join(file))
            .ok()
            .and_then(|s| {
                s.lines()
                    .find_map(|l| l.strip_prefix(key)?.strip_prefix(' ')?.trim().parse().ok())
            })
            .unwrap_or(0)
    }

    pub fn stats(&self) -> CgroupStats {
        CgroupStats {
            memory_peak: self.read_number("memory.peak"),
            oom_kills: self.read_key("memory.events", "oom_kill"),
            cpu_usage: Duration::from_micros(self.read_key("cpu.stat", "usage_usec")),
            throttled_periods: self.read_key("cpu.stat", "nr_throttled"),
            throttled: Duration::from_micros(self.read_key("cpu.stat", "throttled_usec")),
            pids_peak: self.read_number("pids.peak"),
            cleaned_up: false,
        }
    }

    fn populated(&self) -> bool {
        self.read_key("cgroup.events", "populated") != 0
    }

    /// Kills anything still running in the group, waits for it to empty, and
    /// deletes it. Returns whether it was removed.
    pub fn remove(&self) -> bool {
        let deadline = Instant::now() + Duration::from_secs(2);
        if self.populated() {
            self.kill_all();
            while self.populated() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        fs::remove_dir(&self.path).is_ok()
    }
}

/// Moves the calling process into the cgroup whose `cgroup.procs` is at
/// `procs` by writing "0" (meaning "me") to it. Meant for `pre_exec`: it only
/// uses async-signal-safe calls and doesn't allocate.
pub(crate) fn enter_from_child(procs: &CStr) -> io::Result<()> {
    // SAFETY: valid NUL-terminated path; plain open/write/close.
    unsafe {
        let fd = libc::open(procs.as_ptr(), libc::O_WRONLY | libc::O_CLOEXEC);
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let written = libc::write(fd, b"0".as_ptr().cast(), 1);
        let err = io::Error::last_os_error();
        libc::close(fd);
        if written != 1 {
            return Err(err);
        }
    }
    Ok(())
}
