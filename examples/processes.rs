//! Runs misbehaving programs as process jobs and shows the kernel enforcing
//! their limits.
//!
//! Run with: cargo build --release && cargo run --release --example processes
//! (the first command builds `hog`, the misbehaving test program)

use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use runtime::measure::stats::fmt_bytes;
use runtime::{Outcome, ProcessLimits, Requirements, WorkerPool};

const MIB: u64 = 1 << 20;

/// `hog` is built next to this program.
fn hog_path() -> PathBuf {
    // Examples live in target/<profile>/examples/, `hog` in target/<profile>/.
    let exe = std::env::current_exe().unwrap();
    let path = exe.parent().unwrap().parent().unwrap().join("hog");
    if !path.exists() {
        eprintln!(
            "{} not found: run `cargo build --release` first",
            path.display()
        );
        std::process::exit(1);
    }
    path
}

fn main() {
    let hog = hog_path();
    let command = |args: &[&str]| {
        let mut c = Command::new(&hog);
        c.args(args);
        c
    };
    let none = ProcessLimits::default();
    let jobs: Vec<(&str, Command, ProcessLimits)> = vec![
        (
            "well-behaved",
            command(&["--mem", "64", "--spin-ms", "300"]),
            none,
        ),
        (
            "memory hog",
            command(&["--mem", "500"]),
            ProcessLimits {
                memory: Some(200 * MIB),
                ..none
            },
        ),
        (
            "cpu hog",
            command(&["--spin-ms", "60000"]),
            ProcessLimits {
                cpu_seconds: Some(1),
                ..none
            },
        ),
        (
            "never ends",
            command(&["--sleep-ms", "60000"]),
            ProcessLimits {
                wall_timeout: Some(Duration::from_millis(500)),
                ..none
            },
        ),
        ("exits with 3", command(&["--exit", "3"]), none),
        ("missing program", Command::new("/no/such/program"), none),
    ];

    let mut pool = WorkerPool::new(4);
    for (name, cmd, limits) in jobs {
        pool.submit_process(name, Requirements::default(), cmd, limits)
            .unwrap();
    }
    let reports = pool.shutdown();

    println!(
        "{:<16} {:>8} {:>8} {:>10}  outcome",
        "job", "wall", "cpu", "max RSS"
    );
    for r in &reports {
        let p = r.process.as_ref().unwrap();
        let outcome = match &r.outcome {
            Outcome::Completed => "ok".to_string(),
            Outcome::Failed(why) | Outcome::Panicked(why) => why.clone(),
            Outcome::Cancelled => "cancelled".to_string(),
        };
        println!(
            "{:<16} {:>8.0?} {:>8.0?} {:>10}  {outcome}",
            r.name,
            p.wall,
            p.user_cpu + p.system_cpu,
            fmt_bytes(p.max_rss),
        );
        if let Some(line) = p.stderr.lines().next() {
            println!("{:<16} stderr: {line}", "");
        }
    }
}
