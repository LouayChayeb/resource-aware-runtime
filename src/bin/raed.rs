//! raed: the runtime daemon. Accepts process jobs over HTTP, keeps them in a
//! durable queue, runs them on a worker pool and records every result.
//!
//!   cargo run --release --bin raed -- [--listen 127.0.0.1:7878] [--workers N]
//!         [--data DIR]                       SQLite files in DIR (default ./raed-data)
//!         [--postgres URL [--schema NAME] [--lease-secs S]]
//!                                            PostgreSQL instead: several raed processes
//!                                            can share one queue
//!         [--retry-backoff-ms MS]            wait before the first retry (default 1000),
//!                                            doubling after each failure, at most 5 min
//!         [--retention-days N]               delete jobs N days after they finish
//!                                            (default 7; 0 keeps them forever)
//!         [--max-queued N]                   refuse new jobs (503) while N are waiting
//!                                            (default 100000; 0: no limit)
//!         [--default-timeout-secs S]         timeout of jobs that set none (default 3600)
//!         [--max-timeout-secs S]             longest timeout a job may ask for (default
//!                                            86400)
//!         [--max-memory-mb M]                most memory a job may ask for, and what jobs
//!                                            that ask for none get (default: no limit)
//!                                            (0 turns any of these three off)
//!         [--group NAME=MAX]...              at most MAX jobs of group NAME run at once
//!                                            (jobs join one with "group": "NAME")
//!         [--aware [--cores C] [--memory-mb M]]
//!                                            start a job only if its expected CPU and
//!                                            memory (learned per job name) fit in what is
//!                                            free; --workers becomes a ceiling. The budget
//!                                            is this process's cgroup limits (or the whole
//!                                            machine), 90 % of the memory, unless given.
//!                                            It also watches real memory use and memory
//!                                            pressure (PSI) and starts nothing while
//!                                            memory stalls (--no-brake: predictions only)
//!         [--token TOKEN]                    require `Authorization: Bearer TOKEN` on /jobs
//!                                            (or set RAE_TOKEN, which `ps` can't show)
//!
//! Without a token raed only listens on 127.0.0.1 and only answers requests
//! for localhost; to listen on another address, give it a token.
//!
//! Then open http://127.0.0.1:7878 in a browser, or from another terminal:
//!
//!   curl --json '{"name":"hello","program":"echo","args":["hi"]}' localhost:7878/jobs
//!   curl localhost:7878/jobs
//!   curl localhost:7878/jobs/1
//!   curl -X DELETE localhost:7878/jobs/1
//!   curl localhost:7878/metrics
//!
//! `POST /jobs` only accepts `Content-Type: application/json` (`--json`
//! sets it), so other web sites can't submit jobs through your browser.
//!
//! Ctrl+C stops it gracefully: running jobs finish first.

use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;

use runtime::exec::admission::Budget;
use runtime::service::{Backend, GroupLimits, JobLimits, Service, ServiceConfig, stop_on_signals};

/// Every `--group NAME=MAX`, e.g. `--group gpu=1 --group backup=2`.
fn groups(args: &[String]) -> GroupLimits {
    args.windows(2)
        .filter(|w| w[0] == "--group")
        .map(|w| {
            let (name, max) = w[1]
                .split_once('=')
                .expect("--group needs NAME=MAX, e.g. gpu=1");
            let max: u32 = max.parse().expect("--group NAME=MAX: MAX must be a number");
            assert!(max >= 1, "--group {name}: MAX must be at least 1");
            assert!(!name.is_empty(), "--group needs a name");
            (name.to_string(), max)
        })
        .collect()
}

/// A whole number of seconds from `flag` (or `default`); 0 means none.
fn secs_or_none(
    option: &impl Fn(&str) -> Option<String>,
    flag: &str,
    default: u64,
) -> Option<Duration> {
    match option(flag).map_or(default, |s| s.parse().expect(flag)) {
        0 => None,
        s => Some(Duration::from_secs(s)),
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let option = |name: &str| {
        args.iter()
            .position(|a| a == name)
            .and_then(|i| args.get(i + 1).cloned())
    };
    let (backend, where_) = match option("--postgres") {
        Some(url) => {
            let schema = option("--schema").unwrap_or_else(|| "raed".into());
            let lease = option("--lease-secs").map_or(30, |s| s.parse().expect("--lease-secs"));
            let where_ = format!("PostgreSQL schema {schema}, lease {lease} s");
            let lease = Duration::from_secs(lease);
            (Backend::Postgres { url, schema, lease }, where_)
        }
        None => {
            let data = PathBuf::from(option("--data").unwrap_or_else(|| "raed-data".into()));
            std::fs::create_dir_all(&data).expect("cannot create the data directory");
            let where_ = format!("SQLite files in {}", data.display());
            let backend = Backend::Sqlite {
                queue_path: data.join("queue.db"),
                history_path: data.join("history.db"),
            };
            (backend, where_)
        }
    };
    let config = ServiceConfig {
        listen: option("--listen").unwrap_or_else(|| "127.0.0.1:7878".into()),
        backend,
        workers: option("--workers").map_or(4, |w| w.parse().expect("--workers must be a number")),
        max_attempts: 3,
        retry_backoff: Duration::from_millis(
            option("--retry-backoff-ms").map_or(1000, |ms| ms.parse().expect("--retry-backoff-ms")),
        ),
        retention: match option("--retention-days")
            .map_or(7, |d| d.parse().expect("--retention-days"))
        {
            0 => None,
            days => Some(Duration::from_secs(days * 24 * 3600)),
        },
        max_queued: match option("--max-queued")
            .map_or(100_000, |n| n.parse().expect("--max-queued"))
        {
            0 => None,
            n => Some(n),
        },
        groups: groups(&args),
        admission_brake: !args.iter().any(|a| a == "--no-brake"),
        admission: args.iter().any(|a| a == "--aware").then(|| {
            let detected = Budget::detect();
            Budget {
                cores: option("--cores").map_or(detected.cores, |c| c.parse().expect("--cores")),
                memory: option("--memory-mb").map_or(detected.memory, |m| {
                    m.parse::<u64>().expect("--memory-mb") << 20
                }),
            }
        }),
        job_limits: JobLimits {
            default_timeout: secs_or_none(&option, "--default-timeout-secs", 3600),
            max_timeout: secs_or_none(&option, "--max-timeout-secs", 24 * 3600),
            max_memory: match option("--max-memory-mb")
                .map_or(0, |mb| mb.parse::<u64>().expect("--max-memory-mb"))
            {
                0 => None,
                mb => Some(mb << 20),
            },
        },
        // Prefer the environment: every user on the machine can read another
        // process's command line, not its environment.
        token: std::env::var("RAE_TOKEN")
            .ok()
            .or_else(|| option("--token")),
    };

    let stop = stop_on_signals();
    let service = match Service::start(config.clone()) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("raed: cannot start: {e}");
            std::process::exit(1);
        }
    };
    println!(
        "raed listening on http://{} (open it in a browser) with {} workers, data: {where_}",
        service.addr(),
        config.workers
    );
    match config.admission {
        Some(b) => println!(
            "raed: resource-aware admission, budget {:.1} cores, {} MiB (workers: at most {}){}",
            b.cores,
            b.memory >> 20,
            config.workers,
            if config.admission_brake {
                ", memory brake on"
            } else {
                ""
            }
        ),
        None => println!("raed: {} jobs at a time", config.workers),
    }
    println!(
        "raed: {}",
        if config.token.is_some() {
            "the job API requires the token"
        } else {
            "no token: local requests only"
        }
    );

    while !stop.load(Ordering::SeqCst) {
        thread::sleep(Duration::from_millis(100));
    }
    println!("raed: stopping, letting running jobs finish...");
    service.stop();
    match service.wait() {
        Ok(stats) => println!(
            "raed: stopped. {} jobs succeeded, {} failed attempts, {} recovered, \
             {} database errors waited out",
            stats.succeeded, stats.failed_attempts, stats.recovered, stats.store_errors
        ),
        Err(e) => {
            eprintln!("raed: {e}");
            std::process::exit(1);
        }
    }
}
