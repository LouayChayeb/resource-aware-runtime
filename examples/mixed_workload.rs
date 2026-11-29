//! A mixed workload for a running raed, and a report of how it went.
//!
//!   cargo run --release --example mixed_workload -- 127.0.0.1:7878 [SCALE [surprise]]
//!
//! Submits, all at once and in a fixed shuffled order, jobs of four kinds
//! (`hog` must be built: cargo build --release):
//!
//! | name   | what it does                 | needs               |
//! |--------|------------------------------|---------------------|
//! | encode | burns 2 cores for 3 s        | 2 cores, ~200 MiB   |
//! | bigmem | holds 1.2 GiB for 2 s        | ~0 cores, 1.2 GiB   |
//! | crunch | burns 1 core for 2 s         | 1 core, ~50 MiB     |
//! | nap    | sleeps 1 s                   | ~0 cores, ~0 memory |
//!
//! then waits until every job has ended and prints: wall time, jobs done
//! and failed per kind, attempts, jobs retried, and one JSON line.
//! Meant to run against a raed inside `scripts/machine.sh`, which gives it a
//! small "machine" (a cgroup: 4 cores, 3 GiB, no swap) and measures it.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

use runtime::measure::http::{get, post};
use runtime::memory::trace::SplitMix64;
use runtime::service::JobView;

struct Kind {
    name: &'static str,
    count: usize,
    args: &'static [&'static str],
}

const KINDS: [Kind; 4] = [
    Kind {
        name: "encode",
        count: 8,
        args: &["--mem", "200", "--threads", "2", "--spin-ms", "3000"],
    },
    Kind {
        name: "bigmem",
        count: 6,
        args: &["--mem", "1200", "--sleep-ms", "2000"],
    },
    Kind {
        name: "crunch",
        count: 12,
        args: &["--mem", "50", "--spin-ms", "2000"],
    },
    Kind {
        name: "nap",
        count: 40,
        args: &["--sleep-ms", "1000"],
    },
];

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let addr: SocketAddr = args
        .first()
        .map_or("127.0.0.1:7878", String::as_str)
        .parse()
        .expect("address like 127.0.0.1:7878");
    let scale: usize = args
        .get(1)
        .map_or(1, |s| s.parse().expect("SCALE must be a number"));
    // "surprise": the bigmem jobs are replaced by 10 "report" jobs holding a
    // random 100-1100 MiB each, so their name's history predicts badly.
    let surprise = args.get(2).is_some_and(|m| m == "surprise");
    let hog = Path::new("target/release/hog")
        .canonicalize()
        .expect("build hog first: cargo build --release");

    // Every job of every kind, shuffled the same way every time.
    let mut rng = SplitMix64::new(42);
    let mut jobs: Vec<(&str, Vec<String>)> = KINDS
        .iter()
        .filter(|k| !(surprise && k.name == "bigmem"))
        .flat_map(|k| {
            let args: Vec<String> = k.args.iter().map(|a| a.to_string()).collect();
            std::iter::repeat_n((k.name, args), k.count * scale)
        })
        .collect();
    if surprise {
        for _ in 0..10 * scale {
            let mib = (100 + rng.below(1001)).to_string();
            let args = ["--mem", mib.as_str(), "--sleep-ms", "2000"];
            jobs.push(("report", args.iter().map(|a| a.to_string()).collect()));
        }
    }
    for i in (1..jobs.len()).rev() {
        jobs.swap(i, rng.below(i as u64 + 1) as usize);
    }

    // --print: the same jobs as shell command lines, one per line, in the
    // same order, for another tool (scripts/machine_parallel.sh feeds them
    // to GNU parallel).
    if std::env::args().any(|a| a == "--print") {
        for (_, args) in &jobs {
            println!("{} {}", hog.display(), args.join(" "));
        }
        return;
    }

    let start = Instant::now();
    for (name, args) in &jobs {
        let body = serde_json::json!({
            "name": name,
            "program": hog,
            "args": args,
        });
        let (status, answer) = post(addr, "/jobs", &body.to_string()).expect("raed reachable");
        assert!(status.contains("201"), "{status}: {answer}");
    }

    // Wait until nothing is queued or running.
    let all: Vec<JobView> = loop {
        let (_, body) = get(addr, "/jobs").expect("raed reachable");
        let all: Vec<JobView> = serde_json::from_str(&body).expect("job list");
        if all
            .iter()
            .all(|j| matches!(j.state.as_str(), "done" | "failed" | "cancelled"))
        {
            break all;
        }
        thread::sleep(Duration::from_millis(100));
    };
    let wall = start.elapsed().as_secs_f64();

    #[derive(Default)]
    struct Tally {
        done: usize,
        failed: usize,
        attempts: u32,
    }
    let mut per_kind: BTreeMap<&str, Tally> = BTreeMap::new();
    for j in &all {
        let t = per_kind.entry(j.name.as_str()).or_default();
        t.attempts += j.attempts;
        if j.state == "done" {
            t.done += 1;
        } else {
            t.failed += 1;
        }
    }
    let attempts: u32 = all.iter().map(|j| j.attempts).sum();
    let done = all.iter().filter(|j| j.state == "done").count();

    // The API keeps only each job's last error, so this undercounts kills of
    // earlier attempts; scripts/machine.sh reads the exact number of OOM
    // kills from the cgroup.
    let killed_last = all
        .iter()
        .filter(|j| {
            j.last_error
                .as_deref()
                .is_some_and(|e| e.contains("SIGKILL"))
        })
        .count();
    let retried = all.iter().filter(|j| j.attempts > 1).count();

    println!(
        "{} jobs in {wall:.1} s: {done} done, {} failed",
        all.len(),
        all.len() - done
    );
    println!(
        "{:<8} {:>5} {:>7} {:>9}",
        "kind", "done", "failed", "attempts"
    );
    for (name, t) in &per_kind {
        println!("{name:<8} {:>5} {:>7} {:>9}", t.done, t.failed, t.attempts);
    }
    println!(
        "attempts: {attempts}; jobs retried: {retried}; jobs whose last error was SIGKILL: {killed_last}"
    );
    println!(
        "{}",
        serde_json::json!({
            "jobs": all.len(), "wall_s": (wall * 10.0).round() / 10.0, "done": done,
            "failed": all.len() - done, "attempts": attempts, "retried": retried,
            "sigkill_last": killed_last,
        })
    );
}
