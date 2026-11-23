//! Keeping things after the program ends:
//! - `queue` + `runner`: a durable queue of process jobs that survives crashes
//! - job history in a database, two backends behind one trait, so they can be
//!   swapped and run through the same tests:
//! - `sqlite`: a library inside the program, data in one file
//! - `postgres`: a separate server, reached over a network connection

pub mod pg_pool;
pub mod pg_queue;
pub mod postgres;
pub mod queue;
pub mod runner;
pub mod sqlite;

use std::time::Duration;

use crate::exec::job::{JobReport, Outcome};
use crate::isolation::process::ExitKind;

pub type RunId = i64;

pub type StoreError = Box<dyn std::error::Error + Send + Sync>;
pub type StoreResult<T> = Result<T, StoreError>;

/// One stored job, as returned by queries.
#[derive(Debug, Clone, PartialEq)]
pub struct JobRow {
    pub run_id: RunId,
    pub job_id: u64,
    pub name: String,
    pub waited: Duration,
    pub ran: Duration,
    pub outcome: String,
    pub error: Option<String>,
}

/// Totals for every job with the same name.
#[derive(Debug, Clone, PartialEq)]
pub struct NameStats {
    pub name: String,
    pub runs: u64,
    pub failures: u64,
    pub avg_wait: Duration,
    pub avg_run: Duration,
    pub max_run: Duration,
}

/// What both backends can do.
pub trait HistoryStore: Send + Sync {
    fn backend(&self) -> &'static str;
    /// Starts a new run and returns its id.
    fn start_run(&self, workers: usize, scheduler: &str, label: &str) -> StoreResult<RunId>;
    /// Saves reports atomically: all of them or none.
    fn record(&self, run: RunId, reports: &[JobReport]) -> StoreResult<()>;
    /// Every run: id, label, number of jobs.
    fn runs(&self) -> StoreResult<Vec<(RunId, String, u64)>>;
    /// How many jobs of `run` ended with each outcome, sorted by outcome.
    fn outcome_counts(&self, run: RunId) -> StoreResult<Vec<(String, u64)>>;
    /// The `n` jobs with the longest run time, across all runs.
    fn slowest(&self, n: usize) -> StoreResult<Vec<JobRow>>;
    /// Per job name, across all runs, worst failure rate first.
    fn stats_by_name(&self) -> StoreResult<Vec<NameStats>>;
    /// The error of one job: `None` if not stored, `Some(None)` if it succeeded.
    fn error_of(&self, run: RunId, job: u64) -> StoreResult<Option<Option<String>>>;
}

/// A report flattened into the columns both backends store.
pub(crate) struct JobRecord<'a> {
    pub job_id: i64,
    pub name: &'a str,
    pub priority: String,
    pub reserved_bytes: i64,
    pub waited_us: i64,
    pub ran_us: i64,
    pub cpu_us: i64,
    pub allocated_bytes: i64,
    pub peak_bytes: i64,
    pub outcome: &'static str,
    pub error: Option<&'a str>,
    pub exit: Option<String>,
    pub max_rss_bytes: Option<i64>,
}

pub(crate) fn micros(d: Duration) -> i64 {
    d.as_micros().min(i64::MAX as u128) as i64
}

pub(crate) fn from_micros(v: i64) -> Duration {
    Duration::from_micros(v.max(0) as u64)
}

impl<'a> JobRecord<'a> {
    pub(crate) fn from_report(r: &'a JobReport) -> Self {
        let (outcome, error) = match &r.outcome {
            Outcome::Completed => ("completed", None),
            Outcome::Panicked(e) => ("panicked", Some(e.as_str())),
            Outcome::Failed(e) => ("failed", Some(e.as_str())),
            Outcome::Cancelled => ("cancelled", None),
        };
        let exit = r.process.as_ref().map(|p| match &p.exit {
            ExitKind::Exited(code) => format!("exit {code}"),
            ExitKind::Signaled(_, name) => format!("signal {name}"),
            ExitKind::OutOfMemory => "oom".to_string(),
            ExitKind::TimedOut => "timeout".to_string(),
            ExitKind::Cancelled => "cancelled".to_string(),
            ExitKind::FailedToStart(_) => "not started".to_string(),
        });
        // A process job's work runs in the child, not the worker thread.
        let cpu = r
            .process
            .as_ref()
            .map_or(r.usage.cpu, |p| p.user_cpu + p.system_cpu);
        JobRecord {
            job_id: r.id as i64,
            name: &r.name,
            priority: format!("{:?}", r.requirements.priority),
            reserved_bytes: r.requirements.memory as i64,
            waited_us: micros(r.waited),
            ran_us: micros(r.ran),
            cpu_us: micros(cpu),
            allocated_bytes: r.usage.allocated as i64,
            peak_bytes: r.usage.peak as i64,
            outcome,
            error,
            exit,
            max_rss_bytes: r.process.as_ref().map(|p| p.max_rss as i64),
        }
    }
}
