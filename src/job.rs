use std::time::Duration;

use crate::resources::Usage;

pub type JobId = u64;

/// The work a job does. `Send + 'static` because it runs on another thread.
pub type Work = Box<dyn FnOnce() + Send + 'static>;

pub struct Job {
    pub id: JobId,
    pub name: String,
    pub work: Work,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Completed,
    Panicked(String),
}

/// What happened to one job, sent back by the worker that ran it.
#[derive(Debug, Clone)]
pub struct JobReport {
    pub id: JobId,
    pub name: String,
    pub worker: usize,
    /// Time spent in the queue before a worker picked it up.
    pub waited: Duration,
    /// Time spent running.
    pub ran: Duration,
    /// CPU time and memory the job used.
    pub usage: Usage,
    pub outcome: Outcome,
}
