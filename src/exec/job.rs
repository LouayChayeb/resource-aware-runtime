use std::fmt;
use std::time::Duration;

use crate::isolation::process::ProcessReport;
use crate::measure::resources::Usage;

pub type JobId = u64;

/// The work a job does. `Send + 'static` because it runs on another thread.
pub type Work = Box<dyn FnOnce() + Send + 'static>;

/// How urgent a job is. Only the priority scheduler looks at it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Priority {
    Low = 0,
    #[default]
    Normal = 1,
    High = 2,
}

/// What a job says it needs before it is allowed to start.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Requirements {
    /// Bytes reserved from the pool's memory budget while the job runs.
    pub memory: u64,
    pub priority: Priority,
}

impl Requirements {
    /// Reserve `bytes` of the memory budget, normal priority.
    pub fn reserve(bytes: u64) -> Self {
        Requirements {
            memory: bytes,
            ..Self::default()
        }
    }

    pub fn with_priority(self, priority: Priority) -> Self {
        Requirements { priority, ..self }
    }
}

pub struct Job {
    pub id: JobId,
    pub name: String,
    pub requirements: Requirements,
    pub work: Work,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Completed,
    Panicked(String),
    /// A process job that didn't exit with code 0.
    Failed(String),
    /// A process job someone cancelled: killed by the runtime, or never
    /// started. Not a failure: nothing went wrong, and it is never retried.
    Cancelled,
}

/// What happened to one job, sent back by the worker that ran it.
#[derive(Debug, Clone)]
pub struct JobReport {
    pub id: JobId,
    pub name: String,
    pub worker: usize,
    pub requirements: Requirements,
    /// Time spent in the queue before a worker picked it up.
    pub waited: Duration,
    /// Time spent running.
    pub ran: Duration,
    /// CPU time and memory the job used.
    pub usage: Usage,
    pub outcome: Outcome,
    /// Set for jobs submitted with `submit_process`.
    pub process: Option<ProcessReport>,
}

impl JobReport {
    /// True when the job reserved memory but its real peak went above it.
    pub fn exceeded_reservation(&self) -> bool {
        self.requirements.memory > 0 && self.usage.peak > self.requirements.memory
    }
}

/// Why the pool refused a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubmitError {
    /// The queue is at capacity (only from `try_submit_with`).
    QueueFull,
    /// The job asks for more memory than the whole budget, so it could never run.
    TooLarge { requested: u64, budget: u64 },
}

impl fmt::Display for SubmitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SubmitError::QueueFull => write!(f, "queue is full"),
            SubmitError::TooLarge { requested, budget } => write!(
                f,
                "job needs {requested} bytes but the memory budget is {budget} bytes"
            ),
        }
    }
}

impl std::error::Error for SubmitError {}
