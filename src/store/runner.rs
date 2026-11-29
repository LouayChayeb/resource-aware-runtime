//! Moves jobs from a durable queue (any `JobQueue`) into a `WorkerPool` and
//! records how each one ended.

use std::collections::HashMap;
use std::sync::{Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use super::StoreResult;
use super::queue::{Finished, JobOutput, JobQueue};
use crate::exec::admission::{Admission, Needs};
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
    /// Database errors a service runner waited out instead of stopping.
    pub store_errors: usize,
}

/// How often a runner with jobs in flight asks the queue whether any of them
/// were cancelled. Shorter means a faster kill, longer means fewer queries.
pub const CANCEL_CHECK_EVERY: Duration = Duration::from_millis(100);

/// First wait after a database error; it doubles up to `MAX_ERROR_WAIT`.
const MIN_ERROR_WAIT: Duration = Duration::from_millis(100);
const MAX_ERROR_WAIT: Duration = Duration::from_secs(5);
/// An idle runner asks the queue for work after 20 ms, then waits twice as
/// long each time it finds none, up to this. A `Wake` cuts the wait short.
const MAX_IDLE_WAIT: Duration = Duration::from_millis(320);
const MIN_IDLE_WAIT: Duration = Duration::from_millis(20);

/// Wakes an idle runner at once, instead of after its idle wait: `raed`
/// calls `notify` when it accepts a job. The flag remembers a notify that
/// comes while the runner isn't waiting yet, so it can't be lost (the same
/// lost wake-up the worker pool guards against).
#[derive(Default)]
pub struct Wake {
    woken: Mutex<bool>,
    cv: Condvar,
}

impl Wake {
    pub fn notify(&self) {
        *self.woken.lock().unwrap() = true;
        self.cv.notify_all();
    }

    /// Waits until notified or `timeout` passes; true if notified.
    fn wait(&self, timeout: Duration) -> bool {
        let woken = self.woken.lock().unwrap();
        let (mut woken, _) = self
            .cv
            .wait_timeout_while(woken, timeout, |woken| !*woken)
            .unwrap();
        std::mem::replace(&mut *woken, false)
    }
}

/// While stopping, how long to keep trying to save finished results to a
/// database that doesn't answer. Unsaved jobs are recovered and run again
/// later (at-least-once).
const STOP_GIVE_UP_AFTER: Duration = Duration::from_secs(10);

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
///
/// A service runner (`exit_when_empty == false`) survives database errors
/// (a restarted PostgreSQL, a locked SQLite file): it logs them, waits
/// (100 ms, doubling up to 5 s), and goes on, keeping finished results until
/// they can be saved. Ending the thread instead would leave a service that
/// accepts jobs and never runs them. `run_queue` returns the first error.
pub fn serve_queue(
    queue: &dyn JobQueue,
    pool: &mut WorkerPool,
    in_flight: usize,
    stop: &dyn Fn() -> bool,
    exit_when_empty: bool,
    on_report: &mut dyn FnMut(&JobReport),
) -> StoreResult<RunnerStats> {
    let options = ServeOptions {
        in_flight,
        exit_when_empty,
        wake: None,
        admission: None,
    };
    serve_queue_with(queue, pool, stop, on_report, options)
}

/// How `serve_queue_with` runs.
pub struct ServeOptions<'a> {
    /// At most this many jobs claimed at once (with admission: a ceiling).
    pub in_flight: usize,
    /// Return once nothing is left to claim (a batch), instead of waiting
    /// for more (a service).
    pub exit_when_empty: bool,
    /// Ends an idle wait early (see `Wake`).
    pub wake: Option<&'a Wake>,
    /// Claim only jobs whose expected needs fit in what is free (see
    /// `exec::admission`); `None`: as many as `in_flight` allows.
    pub admission: Option<Admission>,
}

/// Like `serve_queue`, with every option.
///
/// Idle, the runner waits 20 ms between looks, doubling to 320 ms: an idle
/// service then costs the database a few queries a second instead of ~50.
/// A job submitted through this process wakes it at once; one submitted
/// elsewhere (another `raed`, or a delayed job coming due) waits at most
/// 320 ms longer.
pub fn serve_queue_with(
    queue: &dyn JobQueue,
    pool: &mut WorkerPool,
    stop: &dyn Fn() -> bool,
    on_report: &mut dyn FnMut(&JobReport),
    options: ServeOptions,
) -> StoreResult<RunnerStats> {
    let ServeOptions {
        in_flight,
        exit_when_empty,
        wake,
        admission,
    } = options;
    let mut runner = Runner {
        queue,
        pool,
        in_flight,
        exit_when_empty,
        on_report,
        stats: RunnerStats::default(),
        running: HashMap::new(),
        admission,
        unsaved: Vec::new(),
        last_recover: None,
        last_heartbeat: Instant::now(),
        last_cancel_check: Instant::now(),
    };
    let mut error_wait = MIN_ERROR_WAIT;
    let mut idle_wait = MIN_IDLE_WAIT;
    let mut failing_since: Option<Instant> = None;
    loop {
        let stopping = stop();
        match runner.step(stopping) {
            Ok(Step::Finished) => return Ok(runner.stats),
            Ok(step) => {
                error_wait = MIN_ERROR_WAIT;
                failing_since = None;
                match step {
                    // Nothing could be claimed: the queue is empty, or its
                    // jobs aren't due yet (delayed). Wait instead of asking
                    // the database again at once, which would spin a core
                    // on queries; longer each time nothing turns up.
                    Step::Idle => {
                        let woken = match wake {
                            Some(wake) => wake.wait(idle_wait),
                            None => {
                                thread::sleep(idle_wait);
                                false
                            }
                        };
                        idle_wait = if woken {
                            MIN_IDLE_WAIT
                        } else {
                            (idle_wait * 2).min(MAX_IDLE_WAIT)
                        };
                    }
                    Step::Waiting => {
                        idle_wait = MIN_IDLE_WAIT;
                        thread::sleep(Duration::from_millis(2));
                    }
                    Step::Progress | Step::Finished => idle_wait = MIN_IDLE_WAIT,
                }
            }
            Err(e) if exit_when_empty => return Err(e),
            Err(e) => {
                runner.stats.store_errors += 1;
                let since = *failing_since.get_or_insert_with(Instant::now);
                if stopping && runner.running.is_empty() && since.elapsed() >= STOP_GIVE_UP_AFTER {
                    eprintln!(
                        "runner: database still failing ({e}); stopping with {} results \
                         unsaved, those jobs will run again",
                        runner.unsaved.len()
                    );
                    return Ok(runner.stats);
                }
                eprintln!("runner: database error, trying again in {error_wait:?}: {e}");
                thread::sleep(error_wait);
                error_wait = (error_wait * 2).min(MAX_ERROR_WAIT);
            }
        }
    }
}

/// A finished attempt, kept until the queue has it.
struct Unsaved {
    queue_id: i64,
    error: Option<String>,
    output: Option<JobOutput>,
    cancelled: bool,
    report: JobReport,
}

enum Step {
    /// Results saved or jobs started this turn.
    Progress,
    /// Jobs are running; none finished.
    Waiting,
    /// Nothing running and nothing to claim.
    Idle,
    /// Stopped, or (with `exit_when_empty`) nothing left to do.
    Finished,
}

struct Runner<'a> {
    queue: &'a dyn JobQueue,
    pool: &'a mut WorkerPool,
    in_flight: usize,
    exit_when_empty: bool,
    on_report: &'a mut dyn FnMut(&JobReport),
    stats: RunnerStats,
    /// Pool job id -> queue job id.
    running: HashMap<JobId, i64>,
    /// Resource-aware admission; `None`: claim as many as there are slots.
    admission: Option<Admission>,
    /// Finished, not yet saved (oldest first).
    unsaved: Vec<Unsaved>,
    last_recover: Option<Instant>,
    last_heartbeat: Instant,
    last_cancel_check: Instant,
}

impl Runner<'_> {
    /// One turn. Any database error ends the turn; the next turn picks up
    /// where this one stopped (nothing is lost: finished jobs wait in
    /// `unsaved`, running ones in `running`).
    fn step(&mut self, stopping: bool) -> StoreResult<Step> {
        let mut progress = self.take_finished();
        progress |= self.save_finished()?;

        // Other runners can die at any time, not only before this one
        // starts, so a long-running runner keeps looking for their abandoned
        // jobs.
        let recover_every = self
            .queue
            .heartbeat_interval()
            .unwrap_or(Duration::from_secs(1));
        if !stopping
            && self
                .last_recover
                .is_none_or(|t| t.elapsed() >= recover_every)
        {
            self.stats.recovered += self.queue.recover()?;
            self.last_recover = Some(Instant::now());
        }
        // Results are saved before more jobs are claimed.
        if !stopping && self.unsaved.is_empty() && self.running.len() < self.in_flight {
            let slots = self.in_flight - self.running.len();
            let claimed = match self.admission.as_mut() {
                // Only jobs whose expected needs fit in what is free.
                Some(admission) => {
                    admission.round();
                    self.queue
                        .claim_fitting(slots, &mut |c| admission.fits(c))?
                }
                None => self.queue.claim(slots)?,
            };
            for job in claimed {
                let name = format!("{} (attempt {})", job.name, job.attempt);
                match self.pool.submit_process(
                    name,
                    Requirements::default(),
                    job.spec.command(),
                    job.spec.limits,
                ) {
                    Ok(pool_id) => {
                        self.running.insert(pool_id, job.id);
                        if let Some(admission) = self.admission.as_mut() {
                            admission.started(pool_id, &job.name);
                        }
                    }
                    // Hand it back as a failed attempt, so it is retried
                    // instead of staying "running" with nobody on it.
                    Err(e) => {
                        self.queue
                            .complete(job.id, Some(&format!("could not start: {e}")))?;
                    }
                }
                progress = true;
            }
        }

        if let Some(every) = self.queue.heartbeat_interval()
            && self.last_heartbeat.elapsed() >= every
        {
            let ids: Vec<i64> = self.running.values().copied().collect();
            self.queue.heartbeat(&ids)?;
            self.last_heartbeat = Instant::now();
        }

        // Kill jobs someone cancelled. Also while stopping: a cancel is how
        // you end a long job that holds up a graceful shutdown.
        if !self.running.is_empty() && self.last_cancel_check.elapsed() >= CANCEL_CHECK_EVERY {
            let ids: Vec<i64> = self.running.values().copied().collect();
            let cancelled = self.queue.cancel_requested(&ids)?;
            for (&pool_id, queue_id) in &self.running {
                if cancelled.contains(queue_id) {
                    self.pool.cancel(pool_id);
                }
            }
            self.last_cancel_check = Instant::now();
        }

        if !self.running.is_empty() || !self.unsaved.is_empty() {
            return Ok(if progress {
                Step::Progress
            } else {
                Step::Waiting
            });
        }
        if stopping {
            return Ok(Step::Finished);
        }
        // Retried jobs are back in `queued` and get claimed above.
        if self.exit_when_empty && self.queue.queued()? == 0 {
            return Ok(Step::Finished);
        }
        Ok(if progress { Step::Progress } else { Step::Idle })
    }

    /// Moves the pool's finished jobs into `unsaved`. True if there were any.
    fn take_finished(&mut self) -> bool {
        let finished = self.pool.take_finished();
        let any = !finished.is_empty();
        for report in finished {
            let Some(queue_id) = self.running.remove(&report.id) else {
                continue;
            };
            // What it really used teaches admission what this name needs.
            if let Some(admission) = self.admission.as_mut() {
                let used = report
                    .process
                    .as_ref()
                    .map(|p| Needs::measured(p.user_cpu + p.system_cpu, p.wall, p.max_rss));
                admission.ended(report.id, used);
            }
            // A cancelled job is reported like a failure to the queue, which
            // turns it into `cancelled` (not a retry) because the cancel flag
            // is set.
            let error = match &report.outcome {
                Outcome::Completed => None,
                Outcome::Failed(e) | Outcome::Panicked(e) => Some(e.clone()),
                Outcome::Cancelled => Some("cancelled, killed by the runtime".to_string()),
            };
            // Keep what the attempt printed and used, so `GET
            // /jobs/{id}/output` can show why it failed, not only that it did.
            let output = report.process.as_ref().map(|p| JobOutput {
                stdout: p.stdout.clone(),
                stderr: p.stderr.clone(),
                ran_ms: p.wall.as_millis() as i64,
                cpu_ms: (p.user_cpu + p.system_cpu).as_millis() as i64,
                max_rss_bytes: p.max_rss as i64,
            });
            self.unsaved.push(Unsaved {
                queue_id,
                error,
                output,
                cancelled: report.outcome == Outcome::Cancelled,
                report,
            });
        }
        any
    }

    /// Saves finished jobs, oldest first, until one fails. Saving one twice
    /// (its output was saved, then `complete` failed) is harmless: the same
    /// values are written again, fenced the same way.
    fn save_finished(&mut self) -> StoreResult<bool> {
        let any = !self.unsaved.is_empty();
        if !any {
            return Ok(false);
        }
        // All of them in one go: on PostgreSQL one transaction, so one wait
        // for the disk instead of one per job. If it fails, all stay unsaved
        // and the next turn tries again.
        let finished: Vec<Finished> = self
            .unsaved
            .iter()
            .map(|f| Finished {
                id: f.queue_id,
                error: f.error.as_deref(),
                output: f.output.as_ref(),
            })
            .collect();
        let results = self.queue.complete_many(&finished)?;
        for (f, accepted) in std::mem::take(&mut self.unsaved).into_iter().zip(results) {
            if !accepted {
                self.stats.rejected += 1;
            } else if f.cancelled {
                self.stats.cancelled += 1;
            } else if f.error.is_none() {
                self.stats.succeeded += 1;
            } else {
                self.stats.failed_attempts += 1;
            }
            (self.on_report)(&f.report);
        }
        Ok(any)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_notify_before_the_wait_is_not_lost() {
        let wake = Wake::default();
        wake.notify();
        let start = Instant::now();
        assert!(wake.wait(Duration::from_secs(5)), "remembered");
        assert!(start.elapsed() < Duration::from_millis(100));
        // Used up: the next wait times out.
        assert!(!wake.wait(Duration::from_millis(20)));
    }

    #[test]
    fn a_notify_ends_a_wait_early() {
        let wake = std::sync::Arc::new(Wake::default());
        let notifier = {
            let wake = std::sync::Arc::clone(&wake);
            thread::spawn(move || {
                thread::sleep(Duration::from_millis(50));
                wake.notify();
            })
        };
        let start = Instant::now();
        assert!(wake.wait(Duration::from_secs(5)));
        assert!(start.elapsed() < Duration::from_secs(1));
        notifier.join().unwrap();
    }
}
