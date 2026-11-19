//! These tests need a delegated cgroup. Run them with:
//!
//!   ./scripts/delegated.sh cargo test --test cgroups
//!
//! Under a plain `cargo test` they print why and pass without checking.

use std::process::Command;
use std::time::Duration;

use runtime::isolation::cgroup::available;
use runtime::{CgroupLimits, ExitKind, ProcessLimits, run_process};

const MIB: u64 = 1 << 20;

macro_rules! require_cgroups {
    () => {
        if let Err(why) = available() {
            eprintln!("skipped: {why}");
            return;
        }
    };
}

fn hog(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_hog"));
    command.args(args);
    command
}

fn with_cgroup(cgroup: CgroupLimits) -> ProcessLimits {
    ProcessLimits {
        cgroup,
        ..Default::default()
    }
}

#[test]
fn going_over_memory_max_gets_the_job_oom_killed() {
    require_cgroups!();
    let limits = with_cgroup(CgroupLimits {
        memory_max: Some(100 * MIB),
        ..Default::default()
    });
    let r = run_process(hog(&["--mem", "300"]), limits);
    assert_eq!(r.exit, ExitKind::OutOfMemory, "{}", r.describe());
    let cg = r.cgroup.unwrap();
    assert!(cg.oom_kills >= 1);
    assert!(cg.memory_peak <= 100 * MIB + MIB, "peak {}", cg.memory_peak);
    assert!(cg.cleaned_up);
}

#[test]
fn memory_max_counts_ram_not_reserved_address_space() {
    require_cgroups!();
    // 1 GiB reserved, 50 MiB touched.
    let args = ["--reserve", "1024", "--mem", "50"];

    let address_space_limit = ProcessLimits {
        memory: Some(200 * MIB),
        ..Default::default()
    };
    let r = run_process(hog(&args), address_space_limit);
    assert!(
        !r.succeeded(),
        "RLIMIT_AS should refuse the 1 GiB reservation"
    );

    let ram_limit = with_cgroup(CgroupLimits {
        memory_max: Some(200 * MIB),
        ..Default::default()
    });
    let r = run_process(hog(&args), ram_limit);
    assert!(r.succeeded(), "{} / {}", r.describe(), r.stderr);
    assert!(r.cgroup.unwrap().memory_peak < 200 * MIB);
}

#[test]
fn cpu_percent_throttles_instead_of_killing() {
    require_cgroups!();
    let limits = with_cgroup(CgroupLimits {
        cpu_percent: Some(25),
        ..Default::default()
    });
    // Spins for 1 s of wall time, but may only use a quarter of a core.
    let r = run_process(hog(&["--spin-ms", "1000"]), limits);
    assert!(r.succeeded(), "{}", r.describe());
    let cg = r.cgroup.unwrap();
    let share = cg.cpu_usage.as_secs_f64() / r.wall.as_secs_f64();
    assert!((0.15..0.40).contains(&share), "cpu share {share:.2}");
    assert!(cg.throttled_periods > 0);
}

#[test]
fn max_pids_stops_a_fork_bomb() {
    require_cgroups!();
    let limits = with_cgroup(CgroupLimits {
        max_pids: Some(5),
        ..Default::default()
    });
    let script = "for i in $(seq 20); do sleep 0.3 & done; wait";
    let mut sh = Command::new("sh");
    sh.args(["-c", script]);
    let r = run_process(sh, limits);
    let cg = r.cgroup.unwrap();
    assert!(cg.pids_peak <= 5, "pids peak {}", cg.pids_peak);
    assert!(!r.stderr.is_empty(), "sh should report failed forks");
}

#[test]
fn a_timeout_kills_everything_the_job_started() {
    require_cgroups!();
    let limits = ProcessLimits {
        wall_timeout: Some(Duration::from_millis(300)),
        cgroup: CgroupLimits {
            max_pids: Some(100),
            ..Default::default()
        },
        ..Default::default()
    };
    let mut sh = Command::new("sh");
    sh.args(["-c", "sleep 100 & sleep 100 & wait"]);
    let r = run_process(sh, limits);
    assert_eq!(r.exit, ExitKind::TimedOut);
    // The cgroup could only be removed because both `sleep`s died too.
    assert!(r.cgroup.unwrap().cleaned_up);
}
