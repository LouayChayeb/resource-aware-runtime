//! Moves jobs from a durable queue (any `JobQueue`) into a `WorkerPool` and
//! records how each one ended.

use std::collections::HashMap;
use std::thread;
use std::time::{Duration, Instant};

use super::StoreResult;
use super::queue::JobQueue;
use crate::exec::job::{JobId, Outcome, Requirements};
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
}

/// Runs queued jobs on `pool` until the queue has nothing left to claim and
/// every started job has finished. Recovers orphaned jobs first, renews
/// leases while jobs run, and keeps at most `in_flight` jobs claimed at once
/// so other runners can take the rest.
pub fn run_queue(
    queue: &dyn JobQueue,
    pool: &mut WorkerPool,
    in_flight: usize,
) -> StoreResult<RunnerStats> {
    let mut stats = RunnerStats {
        recovered: queue.recover()?,
        ..Default::default()
    };
    // Pool job id -> queue job id.
    let mut running: HashMap<JobId, i64> = HashMap::new();
    let mut last_heartbeat = Instant::now();

    loop {
        if running.len() < in_flight {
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

        let finished = pool.take_finished();
        for report in &finished {
            let Some(queue_id) = running.remove(&report.id) else {
                continue;
            };
            let error = match &report.outcome {
                Outcome::Completed => None,
                Outcome::Failed(e) | Outcome::Panicked(e) => Some(e.as_str()),
            };
            if !queue.complete(queue_id, error)? {
                stats.rejected += 1;
            } else if error.is_none() {
                stats.succeeded += 1;
            } else {
                stats.failed_attempts += 1;
            }
        }

        if running.is_empty() {
            // Nothing in flight: stop if there is nothing left to claim
            // (retried jobs are back in `queued` and get claimed above).
            let queued = queue
                .counts()?
                .into_iter()
                .any(|(state, n)| state == "queued" && n > 0);
            if !queued {
                return Ok(stats);
            }
        } else if finished.is_empty() {
            thread::sleep(Duration::from_millis(2));
        }
    }
}
