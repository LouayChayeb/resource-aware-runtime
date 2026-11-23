use std::any::Any;
use std::panic::{self, AssertUnwindSafe};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use crate::exec::job::{Job, JobId, JobReport, Outcome, Requirements, SubmitError};
use crate::exec::scheduler::{Fifo, Pending, Scheduler};
use crate::isolation::process::{self, ProcessLimits};
use crate::measure::metrics::{Gauges, Metrics};
use crate::measure::resources::Meter;
use crate::memory::arena;
use std::collections::HashMap;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};

/// How a pool is sized and what it is allowed to use.
#[derive(Debug, Clone, Copy)]
pub struct PoolConfig {
    /// Number of worker threads.
    pub workers: usize,
    /// Most jobs that can wait in the queue. When it is full, `submit` blocks
    /// (backpressure) and `try_submit_with` refuses (admission control).
    pub queue_capacity: usize,
    /// Total bytes that running jobs may reserve at the same time.
    pub memory_budget: u64,
}

impl Default for PoolConfig {
    fn default() -> Self {
        PoolConfig {
            workers: thread::available_parallelism().map_or(4, |n| n.get()),
            queue_capacity: 1024,
            memory_budget: u64::MAX,
        }
    }
}

struct State {
    /// Waiting jobs. The policy decides which one a free worker starts.
    scheduler: Box<dyn Scheduler>,
    /// Memory reserved by the jobs that are running right now.
    reserved: u64,
    shutting_down: bool,
}

/// Everything the workers share. Workers hold it through an `Arc`.
struct Shared {
    state: Mutex<State>,
    /// Workers wait on this for a job to arrive or for memory to be released.
    job_ready: Condvar,
    /// `submit` waits on this for room in the queue.
    space_free: Condvar,
    config: PoolConfig,
    metrics: Metrics,
}

/// A cheap, cloneable view of a pool's metrics that other threads (such as
/// the metrics HTTP server) can read while the pool runs, and after it shuts
/// down.
#[derive(Clone)]
pub struct MetricsHandle {
    shared: Arc<Shared>,
}

impl MetricsHandle {
    pub fn metrics(&self) -> &Metrics {
        &self.shared.metrics
    }

    /// All metrics in the Prometheus text format.
    pub fn render(&self) -> String {
        let gauges = {
            let state = self.shared.state.lock().unwrap();
            Gauges {
                workers: self.shared.config.workers,
                queued: state.scheduler.len(),
                reserved_bytes: state.reserved,
                budget_bytes: self.shared.config.memory_budget,
            }
        };
        self.shared.metrics.render(gauges)
    }
}

/// A fixed number of worker threads that take jobs from one bounded queue.
/// A scheduling policy picks which job starts next, and a job only starts when
/// its memory reservation fits in the budget.
pub struct WorkerPool {
    shared: Arc<Shared>,
    workers: Vec<JoinHandle<()>>,
    next_id: JobId,
    reports: Receiver<JobReport>,
    /// Cancel flag of each process job that hasn't been reported yet. The
    /// job's worker watches its flag while the child runs.
    cancels: HashMap<JobId, Arc<AtomicBool>>,
}

impl WorkerPool {
    /// A pool with `workers` threads and default limits.
    pub fn new(workers: usize) -> Self {
        Self::with_config(PoolConfig {
            workers,
            ..PoolConfig::default()
        })
    }

    /// A pool that starts jobs in strict arrival order (`Fifo`).
    pub fn with_config(config: PoolConfig) -> Self {
        Self::with_scheduler(config, Box::new(Fifo::default()))
    }

    pub fn with_scheduler(config: PoolConfig, scheduler: Box<dyn Scheduler>) -> Self {
        assert!(config.workers > 0, "a pool needs at least one worker");
        assert!(
            scheduler.is_empty(),
            "the scheduler must start with no jobs"
        );
        assert!(
            config.queue_capacity > 0,
            "the queue needs room for one job"
        );

        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                scheduler,
                reserved: 0,
                shutting_down: false,
            }),
            job_ready: Condvar::new(),
            space_free: Condvar::new(),
            config,
            metrics: Metrics::default(),
        });
        let (tx, rx) = mpsc::channel();

        let workers = (0..config.workers)
            .map(|i| {
                let shared = Arc::clone(&shared);
                let tx = tx.clone();
                thread::Builder::new()
                    .name(format!("worker-{i}"))
                    .spawn(move || worker_loop(i, shared, tx))
                    .expect("failed to spawn worker thread")
            })
            .collect();

        WorkerPool {
            shared,
            workers,
            next_id: 0,
            reports: rx,
            cancels: HashMap::new(),
        }
    }

    pub fn size(&self) -> usize {
        self.workers.len()
    }

    pub fn config(&self) -> PoolConfig {
        self.shared.config
    }

    pub fn scheduler_name(&self) -> &'static str {
        self.shared.state.lock().unwrap().scheduler.name()
    }

    /// Jobs waiting in the queue right now (not counting running ones).
    pub fn queued(&self) -> usize {
        self.shared.state.lock().unwrap().scheduler.len()
    }

    /// Reports of jobs that finished since the last call, without waiting.
    /// Lets a long-running program save results as it goes; `shutdown`
    /// returns whatever is left.
    pub fn take_finished(&mut self) -> Vec<JobReport> {
        let finished: Vec<JobReport> = self.reports.try_iter().collect();
        for report in &finished {
            self.cancels.remove(&report.id);
        }
        finished
    }

    /// Cancels a process job: if it is still queued its child is never
    /// started; if it is running the child is killed (`SIGKILL`, or the whole
    /// cgroup). Either way the job's report says `ExitKind::Cancelled`.
    /// Returns `false` if `id` is not a process job of this pool that is
    /// still unreported (thread jobs can't be stopped from outside).
    pub fn cancel(&mut self, id: JobId) -> bool {
        match self.cancels.get(&id) {
            Some(flag) => {
                flag.store(true, Ordering::SeqCst);
                true
            }
            None => false,
        }
    }

    /// A handle for reading this pool's metrics from any thread.
    pub fn metrics_handle(&self) -> MetricsHandle {
        MetricsHandle {
            shared: Arc::clone(&self.shared),
        }
    }

    /// Queue a job with no memory reservation. Blocks while the queue is full.
    pub fn submit<F>(&mut self, name: impl Into<String>, work: F) -> JobId
    where
        F: FnOnce() + Send + 'static,
    {
        self.enqueue(name.into(), Requirements::default(), Box::new(work), true)
            .expect("a job with no reservation is never rejected when blocking")
    }

    /// Queue a job with requirements. Blocks while the queue is full.
    pub fn submit_with<F>(
        &mut self,
        name: impl Into<String>,
        requirements: Requirements,
        work: F,
    ) -> Result<JobId, SubmitError>
    where
        F: FnOnce() + Send + 'static,
    {
        self.enqueue(name.into(), requirements, Box::new(work), true)
    }

    /// Like `submit_with`, but refuses instead of waiting when the queue is full.
    pub fn try_submit_with<F>(
        &mut self,
        name: impl Into<String>,
        requirements: Requirements,
        work: F,
    ) -> Result<JobId, SubmitError>
    where
        F: FnOnce() + Send + 'static,
    {
        self.enqueue(name.into(), requirements, Box::new(work), false)
    }

    /// Queue a job that runs `command` as a child process under `limits`.
    /// Blocks while the queue is full. The report's `process` field holds the
    /// exit status, CPU time, peak RSS and output; a non-zero exit, a signal
    /// or a timeout makes the outcome `Failed`. `cancel` can stop it.
    pub fn submit_process(
        &mut self,
        name: impl Into<String>,
        requirements: Requirements,
        command: Command,
        limits: ProcessLimits,
    ) -> Result<JobId, SubmitError> {
        let flag = Arc::new(AtomicBool::new(false));
        let watched = Arc::clone(&flag);
        let id = self.submit_with(name, requirements, move || {
            process::record(process::run_process_cancellable(command, limits, &watched));
        })?;
        self.cancels.insert(id, flag);
        Ok(id)
    }

    fn enqueue(
        &mut self,
        name: String,
        requirements: Requirements,
        work: crate::exec::job::Work,
        block: bool,
    ) -> Result<JobId, SubmitError> {
        let config = self.shared.config;
        let metrics = &self.shared.metrics;
        if requirements.memory > config.memory_budget {
            metrics.rejected_too_large.fetch_add(1, Ordering::Relaxed);
            return Err(SubmitError::TooLarge {
                requested: requirements.memory,
                budget: config.memory_budget,
            });
        }

        let mut state = self.shared.state.lock().unwrap();
        while state.scheduler.len() >= config.queue_capacity {
            if !block {
                metrics.rejected_queue_full.fetch_add(1, Ordering::Relaxed);
                return Err(SubmitError::QueueFull);
            }
            state = self.shared.space_free.wait(state).unwrap();
        }

        let id = self.next_id;
        self.next_id += 1;
        state.scheduler.push(Pending::new(Job {
            id,
            name,
            requirements,
            work,
        }));
        drop(state);
        metrics.submitted.fetch_add(1, Ordering::Relaxed);
        self.shared.job_ready.notify_one();
        Ok(id)
    }

    /// Run everything already queued, stop the workers, and return one report
    /// per job, ordered by job id.
    pub fn shutdown(mut self) -> Vec<JobReport> {
        self.stop_workers();
        let mut reports: Vec<JobReport> = self.reports.try_iter().collect();
        reports.sort_by_key(|r| r.id);
        reports
    }

    fn stop_workers(&mut self) {
        self.shared.state.lock().unwrap().shutting_down = true;
        self.shared.job_ready.notify_all();
        for worker in self.workers.drain(..) {
            worker.join().expect("worker thread panicked");
        }
    }
}

impl Drop for WorkerPool {
    /// Dropping the pool without calling `shutdown` still finishes queued jobs
    /// and joins every thread, so no worker is left running.
    fn drop(&mut self) {
        self.stop_workers();
    }
}

fn worker_loop(worker: usize, shared: Arc<Shared>, reports: Sender<JobReport>) {
    let budget = shared.config.memory_budget;
    loop {
        // Hold the lock only long enough to take a job. It is released at the
        // end of this block, before the job runs.
        let queued = {
            let mut state = shared.state.lock().unwrap();
            loop {
                // The policy picks a job that fits the free memory, or none.
                // When it picks none, a running job will release memory and
                // wake us. Every policy picks something once nothing is
                // running, because jobs bigger than the budget are rejected
                // at submit.
                let free = budget - state.reserved;
                if let Some(picked) = state.scheduler.pick(free, Instant::now()) {
                    state.reserved += picked.job.requirements.memory;
                    shared.space_free.notify_one();
                    break picked;
                }
                if state.scheduler.is_empty() && state.shutting_down {
                    return;
                }
                // Sleep until a job arrives, memory is released, or shutdown.
                // `wait` releases the lock while sleeping and takes it back on
                // wake-up.
                state = shared.job_ready.wait(state).unwrap();
            }
        };

        let metrics = &shared.metrics;
        let waited = queued.submitted.elapsed();
        metrics.wait.observe(waited);
        metrics.running.fetch_add(1, Ordering::Relaxed);
        let Job {
            id,
            name,
            requirements,
            work,
        } = queued.job;

        let start = Instant::now();
        let meter = Meter::start();
        let result = panic::catch_unwind(AssertUnwindSafe(work));
        let mut usage = meter.finish();
        let ran = start.elapsed();
        // Empty the worker's scratch arena so the next job starts clean.
        usage.scratch_peak = arena::reset_scratch();
        let process = process::take_last_report();
        let outcome = match (result, &process) {
            (Err(payload), _) => Outcome::Panicked(panic_message(&*payload)),
            (Ok(()), Some(p)) if p.exit == process::ExitKind::Cancelled => Outcome::Cancelled,
            (Ok(()), Some(p)) if !p.succeeded() => Outcome::Failed(p.describe()),
            (Ok(()), _) => Outcome::Completed,
        };

        metrics.running.fetch_sub(1, Ordering::Relaxed);
        metrics.run.observe(ran);
        // A process job's worker thread only waits; the work's CPU time is
        // the child's, from its report.
        let cpu = match &process {
            Some(p) => p.user_cpu + p.system_cpu,
            None => usage.cpu,
        };
        metrics
            .cpu_micros
            .fetch_add(cpu.as_micros() as u64, Ordering::Relaxed);
        metrics
            .allocated_bytes
            .fetch_add(usage.allocated, Ordering::Relaxed);
        let finished = match outcome {
            Outcome::Completed => &metrics.completed,
            Outcome::Panicked(_) => &metrics.panicked,
            Outcome::Failed(_) => &metrics.failed,
            Outcome::Cancelled => &metrics.cancelled,
        };
        finished.fetch_add(1, Ordering::Relaxed);

        // Give the reservation back and wake every waiting worker: a job that
        // didn't fit before may fit now.
        if requirements.memory > 0 {
            shared.state.lock().unwrap().reserved -= requirements.memory;
            shared.job_ready.notify_all();
        }

        // Sending only fails if the pool is gone; then nobody wants the report.
        let _ = reports.send(JobReport {
            id,
            name,
            worker,
            requirements,
            waited,
            ran,
            usage,
            outcome,
            process,
        });
    }
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        s.to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic".to_string()
    }
}
