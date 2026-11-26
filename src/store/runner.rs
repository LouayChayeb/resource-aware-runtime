//! Moves jobs from a durable queue (any `JobQueue`) into a `WorkerPool` and
//! records how each one ended.

use std::collections::HashMap;
use std::thread;
use std::time::{Duration, Instant};

use super::StoreResult;
use super::queue::{JobOutput, JobQueue};
use crate::exec::job::{JobId, JobReport, Outcome, Requirements};
use crate::exec::pool::WorkerPool;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RunnerStats {
    /// Jobs found orphaned (dead runner, expired lease) and put back.
    pub recovered: usize,
    pub succeeded: usize,
    /// Failed attempts (some of them will be retried).
    pub failed_attempts: usize,
    /// Results the queue refused because another runner had taken the job
    /// over in the meantime (fencing).
    pub rejected: usize,
    /// Running jobs this runner killed because someone cancelled them.
    pub cancelled: usize,
}

/// How often a runner with jobs in flight asks the queue whether any of them
/// were cancelled. Shorter means a faster kill, longer means fewer queries.
pub const CANCEL_CHECK_EVERY: Duration = Duration::from_millis(100);

/// Runs queued jobs on `pool` until the queue has nothing left to claim and
/// every started job has finished. Recovers orphaned jobs first, renews
/// leases while jobs run, kills jobs that get cancelled, and keeps at most
/// `in_flight` jobs claimed at once
/// so other runners can take the rest.
pub fn run_queue(
    queue: &dyn JobQueue,
    pool: &mut WorkerPool,
    in_flight: usize,
) -> StoreResult<RunnerStats> {
    serve_queue(queue, pool, in_flight, &|| false, true, &mut |_| {})
}

/// Like `run_queue`, for a long-running service: keeps waiting for new jobs
/// (unless `exit_when_empty`) until `stop()` returns true. Then it stops
/// claiming, lets the jobs already running finish and be recorded, and
/// returns. `on_report` sees every finished job's report.
pub fn serve_queue(
    queue: &dyn JobQueue,
    pool: &mut WorkerPool,
    in_flight: usize,
    stop: &dyn Fn() -> bool,
    exit_when_empty: bool,
    on_report: &mut dyn FnMut(&JobReport),
) -> StoreResult<RunnerStats> {
    let mut stats = RunnerStats {
        recovered: queue.recover()?,
        ..Default::default()
    };
    // Pool job id -> queue job id.
    let mut running: HashMap<JobId, i64> = HashMap::new();
    let mut last_heartbeat = Instant::now();
    // Other runners can die at any time, not only before this one starts, so
    // a long-running runner keeps looking for their abandoned jobs.
    let recover_every = queue.heartbeat_interval().unwrap_or(Duration::from_secs(1));
    let mut last_recover = Instant::now();
    let mut last_cancel_check = Instant::now();

    loop {
        let stopping = stop();
        if !stopping && last_recover.elapsed() >= recover_every {
            stats.recovered += queue.recover()?;
            last_recover = Instant::now();
        }
        if !stopping && running.len() < in_flight {
            for job in queue.claim(in_flight - running.len())? {
                let name = format!("{} (attempt {})", job.name, job.attempt);
                let pool_id = pool.submit_process(
                    name,
                    Requirements::default(),
                    job.spec.command(),
                    job.spec.limits,
                )?;
                running.insert(pool_id, job.id);
            }
        }

        if let Some(every) = queue.heartbeat_interval()
            && last_heartbeat.elapsed() >= every
        {
            let ids: Vec<i64> = running.values().copied().collect();
            queue.heartbeat(&ids)?;
            last_heartbeat = Instant::now();
        }

        // Kill jobs someone cancelled. Also while stopping: a cancel is how
        // you end a long job that holds up a graceful shutdown.
        if !running.is_empty() && last_cancel_check.elapsed() >= CANCEL_CHECK_EVERY {
            let ids: Vec<i64> = running.values().copied().collect();
            let cancelled = queue.cancel_requested(&ids)?;
            for (&pool_id, queue_id) in &running {
                if cancelled.contains(queue_id) {
                    pool.cancel(pool_id);
                }
            }
            last_cancel_check = Instant::now();
        }

        let finished = pool.take_finished();
        for report in &finished {
            let Some(queue_id) = running.remove(&report.id) else {
                continue;
            };
            // A cancelled job is reported like a failure to the queue, which
            // turns it into `cancelled` (not a retry) because the cancel flag
            // is set.
            let error = match &report.outcome {
                Outcome::Completed => None,
                Outcome::Failed(e) | Outcome::Panicked(e) => Some(e.as_str()),
                Outcome::Cancelled => Some("cancelled, killed by the runtime"),
            };
            let was_cancelled = report.outcome == Outcome::Cancelled;
            // Keep what the attempt printed and used, so `GET
            // /jobs/{id}/output` can show why it failed, not only that it did.
            if let Some(p) = &report.process {
                let output = JobOutput {
                    stdout: p.stdout.clone(),
                    stderr: p.stderr.clone(),
                    ran_ms: p.wall.as_millis() as i64,
                    cpu_ms: (p.user_cpu + p.system_cpu).as_millis() as i64,
                    max_rss_bytes: p.max_rss as i64,
                };
                queue.record_output(queue_id, &output)?;
            }
            if !queue.complete(queue_id, error)? {
                stats.rejected += 1;
            } else if was_cancelled {
                stats.cancelled += 1;
            } else if error.is_none() {
                stats.succeeded += 1;
            } else {
                stats.failed_attempts += 1;
            }
            on_report(report);
        }

        if running.is_empty() {
            if stopping {
                return Ok(stats);
            }
            // Nothing in flight: stop if there is nothing left to claim
            // (retried jobs are back in `queued` and get claimed above).
            let queued = queue
                .counts()?
                .into_iter()
                .any(|(state, n)| state == "queued" && n > 0);
            if !queued && exit_when_empty {
                return Ok(stats);
            }
            // Nothing could be claimed: the queue is empty, or its jobs
            // aren't due yet (delayed). Wait a little instead of asking the
            // database again at once, which would spin a core on queries.
            thread::sleep(Duration::from_millis(20));
        } else if finished.is_empty() {
            thread::sleep(Duration::from_millis(2));
        }
    }
}
