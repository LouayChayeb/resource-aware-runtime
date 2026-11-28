//! What the durable queue itself costs per job: claim 8, complete them,
//! repeat, with no processes run. Three cases per backend:
//!
//! - no groups: the runner knows no groups, so a claim is one `UPDATE`;
//! - groups, none used: the runner knows a group, so every claim takes the
//!   group-aware path (count running per group, pick, then mark), but the
//!   jobs are ungrouped;
//! - all in one group of 8: every job belongs to the group.
//!
//! Run with: cargo bench --bench claim
//! (PostgreSQL cases need ./scripts/postgres.sh up; skipped without it.)

use std::time::{Duration, Instant};

use runtime::store::postgres::database_url;
use runtime::{DurableQueue, EnqueueOptions, GroupLimits, JobQueue, PgQueue, ProcessSpec};

const BATCH: usize = 8;

/// Jobs per second through claim + complete, for `jobs` queued jobs.
fn measure(q: &dyn JobQueue, jobs: usize, group: Option<&str>) -> f64 {
    let options = EnqueueOptions {
        group,
        ..Default::default()
    };
    for i in 0..jobs {
        q.enqueue_with(&format!("job {i}"), &ProcessSpec::new("true"), options)
            .unwrap();
    }
    let start = Instant::now();
    let mut done = 0;
    while done < jobs {
        let claimed = q.claim(BATCH).unwrap();
        assert!(!claimed.is_empty(), "stuck after {done} jobs");
        for job in &claimed {
            q.complete(job.id, None).unwrap();
        }
        done += claimed.len();
    }
    jobs as f64 / start.elapsed().as_secs_f64()
}

fn groups(on: bool) -> GroupLimits {
    if on {
        [("db".to_string(), BATCH as u32)].into()
    } else {
        GroupLimits::new()
    }
}

const CASES: [(&str, bool, Option<&str>); 3] = [
    ("no groups", false, None),
    ("groups, none used", true, None),
    ("all in one group of 8", true, Some("db")),
];

/// Runs every case `ROUNDS` times, interleaved (so warm-up and background
/// noise hit all cases alike), and prints each case's best rate.
const ROUNDS: usize = 3;

fn report(title: &str, mut run: impl FnMut(usize, bool, Option<&str>) -> f64) {
    println!("{title} (best of {ROUNDS}):");
    let mut best = [0.0f64; CASES.len()];
    for _ in 0..ROUNDS {
        for (i, (_, with_groups, group)) in CASES.iter().enumerate() {
            best[i] = best[i].max(run(i, *with_groups, *group));
        }
    }
    for ((label, _, _), rate) in CASES.iter().zip(best) {
        println!("  {label:<24} {rate:>8.0} jobs/s");
    }
}

fn sqlite() {
    const JOBS: usize = 5_000;
    report(
        &format!("SQLite, {JOBS} jobs, claim {BATCH} at a time"),
        |i, with_groups, group| {
            let path =
                std::env::temp_dir().join(format!("rae-bench-claim-{}-{i}.db", std::process::id()));
            for suffix in ["", "-wal", "-shm"] {
                let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
            }
            let q = DurableQueue::open(&path, 1)
                .unwrap()
                .with_groups(groups(with_groups));
            measure(&q, JOBS, group)
        },
    );
}

fn postgres() {
    const JOBS: usize = 1_000;
    let schema = format!("bench_claim_{}", std::process::id());
    let connect = || PgQueue::connect(&database_url(), &schema, Duration::from_secs(30), 1);
    if let Err(e) = connect() {
        println!("PostgreSQL skipped: {e} (start it with ./scripts/postgres.sh up)");
        return;
    }
    report(
        &format!("PostgreSQL, {JOBS} jobs, claim {BATCH} at a time"),
        |_, with_groups, group| {
            measure(
                &connect().unwrap().with_groups(groups(with_groups)),
                JOBS,
                group,
            )
        },
    );
    if let Ok(mut c) = postgres::Client::connect(&database_url(), postgres::NoTls) {
        let _ = c.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"));
    }
}

fn main() {
    sqlite();
    postgres();
}
