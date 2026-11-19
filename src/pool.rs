use std::any::Any;
use std::collections::VecDeque;
use std::panic::{self, AssertUnwindSafe};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use crate::job::{Job, JobId, JobReport, Outcome};
use crate::resources::Meter;

struct Queued {
    job: Job,
    submitted: Instant,
}

struct State {
    queue: VecDeque<Queued>,
    shutting_down: bool,
}

/// Everything the workers share. Workers hold it through an `Arc`.
struct Shared {
    state: Mutex<State>,
    job_ready: Condvar,
}

/// A fixed number of worker threads that take jobs from one shared queue.
pub struct WorkerPool {
    shared: Arc<Shared>,
    workers: Vec<JoinHandle<()>>,
    next_id: JobId,
    reports: Receiver<JobReport>,
}

impl WorkerPool {
    pub fn new(size: usize) -> Self {
        assert!(size > 0, "a pool needs at least one worker");

        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                queue: VecDeque::new(),
                shutting_down: false,
            }),
            job_ready: Condvar::new(),
        });
        let (tx, rx) = mpsc::channel();

        let workers = (0..size)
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
        }
    }

    pub fn size(&self) -> usize {
        self.workers.len()
    }

    /// Queue a job and wake one idle worker. Returns the job's id.
    pub fn submit<F>(&mut self, name: impl Into<String>, work: F) -> JobId
    where
        F: FnOnce() + Send + 'static,
    {
        let id = self.next_id;
        self.next_id += 1;

        let job = Job {
            id,
            name: name.into(),
            work: Box::new(work),
        };
        self.shared.state.lock().unwrap().queue.push_back(Queued {
            job,
            submitted: Instant::now(),
        });
        self.shared.job_ready.notify_one();
        id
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
    loop {
        // Hold the lock only long enough to take a job. It is released at the
        // end of this block, before the job runs.
        let queued = {
            let mut state = shared.state.lock().unwrap();
            loop {
                if let Some(queued) = state.queue.pop_front() {
                    break queued;
                }
                if state.shutting_down {
                    return;
                }
                // Sleep until `submit` or `shutdown` calls notify. `wait` releases
                // the lock while sleeping and takes it back on wake-up.
                state = shared.job_ready.wait(state).unwrap();
            }
        };

        let waited = queued.submitted.elapsed();
        let Job { id, name, work } = queued.job;

        let start = Instant::now();
        let meter = Meter::start();
        let result = panic::catch_unwind(AssertUnwindSafe(work));
        let usage = meter.finish();
        let ran = start.elapsed();
        let outcome = match result {
            Ok(()) => Outcome::Completed,
            Err(payload) => Outcome::Panicked(panic_message(&*payload)),
        };

        // Sending only fails if the pool is gone; then nobody wants the report.
        let _ = reports.send(JobReport {
            id,
            name,
            worker,
            waited,
            ran,
            usage,
            outcome,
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
