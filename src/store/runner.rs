//! Moves jobs from a `DurableQueue` into a `WorkerPool` and records how each
//! one ended.

use std::collections::HashMap;
use std::thread;
use std::time::Duration;

use super::StoreResult;
use super::queue::DurableQueue;
use crate::exec::job::{JobId, Outcome, Requirements};
use crate::exec::pool::WorkerPool;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RunnerStats {
    /// Jobs found orphaned by a dead runner and put back at startup.
    pub recovered: usize,
    pub succeeded: usize,
    /// Failed attempts (some of them will be retried).
    pub failed_attempts: usize,
}

/// Runs queued jobs on `pool` until the queue has nothing left to claim and
/// every started job has finished. Recovers orphaned jobs first. Keeps at
/// most `in_flight` jobs claimed at once, so other runners can take the rest.
pub fn run_queue(
    queue: &DurableQueue,
    pool: &mut WorkerPool,
    in_flight: usize,
) -> StoreResult<RunnerStats> {
    let mut stats = RunnerStats {
        recovered: queue.recover()?,
        ..Default::default()
    };
    // Pool job id -> queue job id.
    let mut running: HashMap<JobId, i64> = HashMap::new();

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

        let finished = pool.take_finished();
        for report in &finished {
            let Some(queue_id) = running.remove(&report.id) else {
                continue;
            };
            match &report.outcome {
                Outcome::Completed => {
                    queue.complete(queue_id, None)?;
                    stats.succeeded += 1;
                }
                Outcome::Failed(e) | Outcome::Panicked(e) => {
                    queue.complete(queue_id, Some(e))?;
                    stats.failed_attempts += 1;
                }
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
