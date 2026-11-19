//! Process jobs with cgroup limits next to the same jobs with rlimits.
//!
//! Run with:
//!   cargo build --release --bins --examples
//!   ./scripts/delegated.sh ./target/release/examples/cgroups

use std::process::Command;
use std::time::Duration;

use runtime::isolation::cgroup::available;
use runtime::measure::stats::fmt_bytes;
use runtime::{CgroupLimits, ProcessLimits, Requirements, WorkerPool};

const MIB: u64 = 1 << 20;

fn main() {
    if let Err(why) = available() {
        eprintln!("cgroups unavailable: {why}");
        std::process::exit(1);
    }
    // Examples live in target/<profile>/examples/, `hog` in target/<profile>/.
    let exe = std::env::current_exe().unwrap();
    let hog_path = exe.parent().unwrap().parent().unwrap().join("hog");
    let hog = |args: &[&str]| {
        let mut c = Command::new(&hog_path);
        c.args(args);
        c
    };
    let sh = |script: &str| {
        let mut c = Command::new("sh");
        c.args(["-c", script]);
        c
    };
    let none = ProcessLimits::default();
    let cg = |cgroup: CgroupLimits| ProcessLimits { cgroup, ..none };

    let jobs: Vec<(&str, Command, ProcessLimits)> = vec![
        (
            "reserve 1G, RLIMIT_AS 200M",
            hog(&["--reserve", "1024", "--mem", "50"]),
            ProcessLimits {
                memory: Some(200 * MIB),
                ..none
            },
        ),
        (
            "reserve 1G, cgroup 200M",
            hog(&["--reserve", "1024", "--mem", "50"]),
            cg(CgroupLimits {
                memory_max: Some(200 * MIB),
                ..Default::default()
            }),
        ),
        (
            "touch 500M, cgroup 200M",
            hog(&["--mem", "500"]),
            cg(CgroupLimits {
                memory_max: Some(200 * MIB),
                ..Default::default()
            }),
        ),
        (
            "spin 1s, cgroup 25% cpu",
            hog(&["--spin-ms", "1000"]),
            cg(CgroupLimits {
                cpu_percent: Some(25),
                ..Default::default()
            }),
        ),
        (
            "fork 20, cgroup 5 pids",
            sh("for i in $(seq 20); do sleep 0.3 & done; wait"),
            cg(CgroupLimits {
                max_pids: Some(5),
                ..Default::default()
            }),
        ),
        (
            "children, no cgroup",
            sh("sleep 30 & sleep 30 & wait"),
            ProcessLimits {
                wall_timeout: Some(Duration::from_millis(300)),
                ..none
            },
        ),
        (
            "children, cgroup",
            sh("sleep 30 & sleep 30 & wait"),
            ProcessLimits {
                wall_timeout: Some(Duration::from_millis(300)),
                cgroup: CgroupLimits {
                    max_pids: Some(100),
                    ..Default::default()
                },
                ..none
            },
        ),
    ];

    let mut pool = WorkerPool::new(4);
    for (name, command, limits) in jobs {
        pool.submit_process(name, Requirements::default(), command, limits)
            .unwrap();
    }
    let reports = pool.shutdown();

    println!(
        "{:<27} {:>7} {:>9} {:>9} {:>10} {:>5}  outcome",
        "job", "wall", "cpu", "mem peak", "throttled", "pids"
    );
    for r in &reports {
        let p = r.process.as_ref().unwrap();
        let (peak, throttled, pids, cpu) = match &p.cgroup {
            Some(c) => (
                fmt_bytes(c.memory_peak),
                format!("{:.0?}", c.throttled),
                c.pids_peak.to_string(),
                c.cpu_usage,
            ),
            None => (
                format!("{} rss", fmt_bytes(p.max_rss)),
                "-".into(),
                "-".into(),
                p.user_cpu + p.system_cpu,
            ),
        };
        println!(
            "{:<27} {:>7.0?} {:>9.0?} {:>9} {:>10} {:>5}  {}",
            r.name,
            p.wall,
            cpu,
            peak,
            throttled,
            pids,
            p.describe()
        );
    }
}
