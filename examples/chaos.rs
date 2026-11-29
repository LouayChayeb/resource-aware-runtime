//! Chaos run: real raeds sharing one PostgreSQL queue are killed, frozen and
//! cut off from their database while jobs run; afterwards the promises are
//! checked against what really happened.
//!
//!   ./scripts/postgres.sh up
//!   cargo build --release && cargo run --release --example chaos -- [kill|freeze|db|all] [SEED]
//!
//! Each job appends "start NAME NANOS" and "end NAME NANOS" to a shared log,
//! so the run can be checked against the queue:
//!
//! - no accepted job is lost (every id is still in the queue);
//! - every job reaches a final state;
//! - every job the queue calls `done` really ran to its end at least once;
//! - jobs of group `g` (limit 2) never ran more than 2 at once
//!   (checked strictly unless raeds were frozen: see below);
//! - no job process outlives the run (orphans).
//!
//! It also reports how many jobs ran more than once (at-least-once).
//!
//! Freezing a raed (SIGSTOP) past its lease is the case leases can't tell
//! from death: its jobs keep running while another raed runs them again, so
//! a group can then physically run over its limit. That is reported, not
//! counted as a broken promise.

use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use runtime::measure::http::{get, post};
use runtime::memory::trace::SplitMix64;
use runtime::service::JobView;
use runtime::store::postgres::database_url;

const RAEDS: usize = 3;
const JOBS: usize = 60;
const GROUP_LIMIT: usize = 2;
const LEASE_SECS: u64 = 2;
const CHAOS_FOR: Duration = Duration::from_secs(25);

struct Raed {
    port: u16,
    child: Option<Child>,
    frozen_until: Option<Instant>,
}

impl Raed {
    fn addr(&self) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], self.port))
    }
    fn alive(&self) -> bool {
        self.child.is_some() && self.frozen_until.is_none()
    }
}

fn start(port: u16, schema: &str, dir: &std::path::Path) -> Child {
    let log = fs::File::create(dir.join(format!("raed-{port}.log"))).unwrap();
    Command::new("target/release/raed")
        .args([
            "--listen",
            &format!("127.0.0.1:{port}"),
            "--postgres",
            &database_url(),
            "--schema",
            schema,
            "--lease-secs",
            &LEASE_SECS.to_string(),
            "--workers",
            "4",
            "--group",
            &format!("g={GROUP_LIMIT}"),
            "--retry-backoff-ms",
            "100",
        ])
        .stdout(Stdio::from(log.try_clone().unwrap()))
        .stderr(Stdio::from(log))
        .spawn()
        .expect("build raed first: cargo build --release")
}

fn signal(child: &Child, sig: libc::c_int) {
    // SAFETY: kill only sends a signal to our own child process.
    unsafe {
        libc::kill(child.id() as libc::pid_t, sig);
    }
}

/// Live processes whose command line contains `marker` and, if given, a
/// `--tag` starting with `tag_prefix`. Reads /proc directly.
fn job_processes(marker: &str, tag_prefix: Option<&str>) -> usize {
    let Ok(dir) = fs::read_dir("/proc") else {
        return 0;
    };
    dir.filter_map(Result::ok)
        .filter(|e| {
            e.file_name()
                .to_string_lossy()
                .bytes()
                .all(|b| b.is_ascii_digit())
        })
        .filter_map(|e| fs::read(e.path().join("cmdline")).ok())
        .filter(|cmd| {
            let args: Vec<&[u8]> = cmd.split(|&b| b == 0).collect();
            let has_marker = args.contains(&marker.as_bytes());
            let tagged = match tag_prefix {
                None => true,
                Some(prefix) => args
                    .windows(2)
                    .any(|w| w[0] == b"--tag" && w[1].starts_with(prefix.as_bytes())),
            };
            has_marker && tagged
        })
        .count()
}

fn wait_ready(addr: SocketAddr) -> bool {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if get(addr, "/health").is_ok_and(|(s, _)| s.contains("200")) {
            return true;
        }
        thread::sleep(Duration::from_millis(50));
    }
    false
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mode = args.first().map_or("all", String::as_str).to_string();
    let seed: u64 = args.get(1).map_or(1, |s| s.parse().expect("SEED"));
    let (kill, freeze, db) = match mode.as_str() {
        "kill" => (true, false, false),
        "freeze" => (false, true, false),
        "db" => (false, false, true),
        "all" => (true, true, true),
        other => panic!("mode {other:?}: use kill, freeze, db or all"),
    };
    let mut rng = SplitMix64::new(seed);
    let run = format!("{}-{seed}", std::process::id());
    let schema = format!("chaos_{}", run.replace('-', "_"));
    let dir = PathBuf::from(format!("/tmp/rae-chaos-{run}"));
    fs::create_dir_all(&dir).unwrap();
    let log = dir.join("runs.log");
    fs::write(&log, "").unwrap();
    let hog =
        fs::canonicalize("target/release/hog").expect("build hog first: cargo build --release");
    // Every job process carries the log path in its command line.
    let marker = log.display().to_string();
    // Samples, every 20 ms, how many group-g job processes are alive: what
    // really runs at once, kills included (a killed job writes no end line).
    let stop_sampling = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let most_alive = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let sampler = {
        let (stop, most, marker) = (stop_sampling.clone(), most_alive.clone(), marker.clone());
        thread::spawn(move || {
            use std::sync::atomic::Ordering::SeqCst;
            while !stop.load(SeqCst) {
                most.fetch_max(job_processes(&marker, Some("g-")), SeqCst);
                thread::sleep(Duration::from_millis(20));
            }
        })
    };

    let base_port = 7700 + (seed % 50) as u16 * 4;
    let mut raeds: Vec<Raed> = (0..RAEDS)
        .map(|i| {
            let port = base_port + i as u16;
            Raed {
                port,
                child: Some(start(port, &schema, &dir)),
                frozen_until: None,
            }
        })
        .collect();
    for r in &raeds {
        assert!(wait_ready(r.addr()), "raed on {} didn't start", r.port);
    }

    // Submit: every third job in group g. Each sleeps JOB_SECS (default
    // 0.5) between its start and end lines; longer than the lease, a killed
    // raed's job is taken over while it may still be running.
    let job_secs = std::env::var("JOB_SECS").unwrap_or_else(|_| "0.5".into());
    let mut accepted: BTreeMap<i64, String> = BTreeMap::new();
    for n in 0..JOBS {
        let grouped = n % 3 == 0;
        let name = if grouped {
            format!("g-{n}")
        } else {
            format!("job-{n}")
        };
        // One process (hog) that logs its own start and end: killing it
        // stops all of it, and its command line names the run's log, so
        // the sampler and the orphan check can find it.
        let ms = (job_secs.parse::<f64>().expect("JOB_SECS") * 1000.0) as u64;
        let args = [
            "--log".to_string(),
            marker.clone(),
            "--tag".to_string(),
            name.clone(),
            "--sleep-ms".to_string(),
            ms.to_string(),
        ];
        let mut body = serde_json::json!({ "name": name, "program": hog, "args": args });
        if grouped {
            body["group"] = "g".into();
        }
        let r = &raeds[n % RAEDS];
        let (status, answer) = post(r.addr(), "/jobs", &body.to_string()).unwrap();
        assert!(status.contains("201"), "{status} {answer}");
        let id = serde_json::from_str::<serde_json::Value>(&answer).unwrap()["id"]
            .as_i64()
            .unwrap();
        accepted.insert(id, name);
    }

    // Chaos.
    let mut actions: Vec<String> = Vec::new();
    let chaos_start = Instant::now();
    let mut db_restarted = false;
    while chaos_start.elapsed() < CHAOS_FOR {
        thread::sleep(Duration::from_millis(300 + rng.below(700)));
        // Thaw what was frozen long enough.
        for r in &mut raeds {
            if r.frozen_until.is_some_and(|t| Instant::now() >= t) {
                signal(r.child.as_ref().unwrap(), libc::SIGCONT);
                r.frozen_until = None;
                actions.push(format!(
                    "{:5.1}s thaw {}",
                    chaos_start.elapsed().as_secs_f64(),
                    r.port
                ));
            }
        }
        let i = rng.below(RAEDS as u64) as usize;
        let roll = rng.below(10);
        let t = chaos_start.elapsed().as_secs_f64();
        if kill && roll < 3 && raeds[i].alive() {
            let mut child = raeds[i].child.take().unwrap();
            signal(&child, libc::SIGKILL);
            let _ = child.wait();
            actions.push(format!("{t:5.1}s kill -9 {}", raeds[i].port));
            thread::sleep(Duration::from_millis(200 + rng.below(800)));
            raeds[i].child = Some(start(raeds[i].port, &schema, &dir));
            actions.push(format!(
                "{:5.1}s restart {}",
                chaos_start.elapsed().as_secs_f64(),
                raeds[i].port
            ));
        } else if freeze && (3..5).contains(&roll) && raeds[i].alive() {
            signal(raeds[i].child.as_ref().unwrap(), libc::SIGSTOP);
            // Longer than the lease: other raeds take its jobs over.
            raeds[i].frozen_until = Some(Instant::now() + Duration::from_secs(LEASE_SECS + 2));
            actions.push(format!("{t:5.1}s freeze {}", raeds[i].port));
        } else if db && roll == 9 && !db_restarted {
            let _ = Command::new("docker")
                .args(["restart", "-t", "0", "rae-postgres"])
                .output();
            db_restarted = true;
            actions.push(format!("{t:5.1}s restart PostgreSQL"));
        }
    }
    for r in &mut raeds {
        if r.frozen_until.take().is_some() {
            signal(r.child.as_ref().unwrap(), libc::SIGCONT);
        }
    }
    println!("chaos ({mode}, seed {seed}):");
    for a in &actions {
        println!("  {a}");
    }

    // Let everything finish.
    let deadline = Instant::now() + Duration::from_secs(90);
    let jobs: Vec<JobView> = loop {
        let listed = raeds
            .iter()
            .find_map(|r| {
                get(r.addr(), "/jobs")
                    .ok()
                    .filter(|(s, _)| s.contains("200"))
            })
            .map(|(_, body)| serde_json::from_str::<Vec<JobView>>(&body).unwrap());
        if let Some(jobs) = listed
            && jobs.len() >= accepted.len()
            && jobs
                .iter()
                .all(|j| matches!(j.state.as_str(), "done" | "failed" | "cancelled"))
        {
            break jobs;
        }
        assert!(Instant::now() < deadline, "jobs never all finished");
        thread::sleep(Duration::from_millis(200));
    };

    // Stop the raeds gracefully, then look for job processes still alive.
    for r in &mut raeds {
        if let Some(mut child) = r.child.take() {
            signal(&child, libc::SIGTERM);
            let _ = child.wait();
        }
    }
    let orphans = job_processes(&marker, None);
    stop_sampling.store(true, std::sync::atomic::Ordering::SeqCst);
    sampler.join().unwrap();
    let most = most_alive.load(std::sync::atomic::Ordering::SeqCst) as i32;

    // What really ran, from the log.
    let text = fs::read_to_string(&log).unwrap();
    let mut starts: BTreeMap<String, Vec<u128>> = BTreeMap::new();
    let mut ends: BTreeMap<String, Vec<u128>> = BTreeMap::new();
    for line in text.lines() {
        let mut f = line.split_whitespace();
        if let (Some(kind), Some(name), Some(Ok(ns))) =
            (f.next(), f.next(), f.next().map(str::parse))
        {
            match kind {
                "start" => starts.entry(name.into()).or_default().push(ns),
                "end" => ends.entry(name.into()).or_default().push(ns),
                _ => {}
            }
        }
    }
    let by_id: BTreeMap<i64, &JobView> = jobs.iter().map(|j| (j.id, j)).collect();
    let lost: Vec<&i64> = accepted
        .keys()
        .filter(|id| !by_id.contains_key(id))
        .collect();
    let not_final: Vec<i64> = jobs
        .iter()
        .filter(|j| !matches!(j.state.as_str(), "done" | "failed" | "cancelled"))
        .map(|j| j.id)
        .collect();
    let done_never_ended: Vec<&str> = jobs
        .iter()
        .filter(|j| j.state == "done" && !ends.contains_key(&j.name))
        .map(|j| j.name.as_str())
        .collect();
    let failed: Vec<String> = jobs
        .iter()
        .filter(|j| j.state != "done")
        .map(|j| format!("{} ({}): {:?}", j.name, j.state, j.last_error))
        .collect();
    let ran_twice = starts.values().filter(|s| s.len() > 1).count();
    let attempts: u32 = jobs.iter().map(|j| j.attempts).sum();

    println!(
        "jobs: {} accepted, {} done, {} not done",
        accepted.len(),
        jobs.iter().filter(|j| j.state == "done").count(),
        failed.len()
    );
    println!("attempts: {attempts}; jobs that ran more than once: {ran_twice}");
    println!("group g: at most {most} job processes alive at once (limit {GROUP_LIMIT})");
    println!("job processes still alive after raeds stopped: {orphans}");
    for f in &failed {
        println!("  not done: {f}");
    }

    let mut broken = Vec::new();
    if !lost.is_empty() {
        broken.push(format!("lost jobs: {lost:?}"));
    }
    if !not_final.is_empty() {
        broken.push(format!("jobs not in a final state: {not_final:?}"));
    }
    if !done_never_ended.is_empty() {
        broken.push(format!(
            "done but never ran to the end: {done_never_ended:?}"
        ));
    }
    if !freeze && most > GROUP_LIMIT as i32 {
        broken.push(format!("group g ran {most} at once (limit {GROUP_LIMIT})"));
    }
    if orphans > 0 {
        broken.push(format!("{orphans} job processes outlived the raeds"));
    }
    if let Ok(mut c) = postgres::Client::connect(&database_url(), postgres::NoTls) {
        // KEEP=1: show every attempt of the jobs that didn't end done (from
        // the history: which raed run made it and how it ended), and keep
        // the schema for a closer look.
        if std::env::var("KEEP").is_ok_and(|v| v == "1") {
            for j in jobs.iter().filter(|j| j.state != "done") {
                let rows = c
                    .query(
                        &format!(
                            "SELECT run_id, name, outcome, ran_us / 1000 FROM {schema}.jobs
                              WHERE name LIKE $1 ORDER BY name"
                        ),
                        &[&format!("{} (attempt %", j.name)],
                    )
                    .unwrap_or_default();
                println!("  history of {} ({} attempts):", j.name, j.attempts);
                for r in rows {
                    let (run, name, outcome, ms): (i64, String, String, i64) =
                        (r.get(0), r.get(1), r.get(2), r.get(3));
                    println!("    run {run}: {name}: {outcome} after {ms} ms");
                }
            }
            println!("schema kept: {schema}");
        } else {
            let _ = c.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"));
        }
    }
    if broken.is_empty() {
        println!("RESULT: every promise held");
        let _ = fs::remove_dir_all(&dir);
    } else {
        println!("RESULT: BROKEN (logs in {})", dir.display());
        for b in &broken {
            println!("  - {b}");
        }
        std::process::exit(1);
    }
}
