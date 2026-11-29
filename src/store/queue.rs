//! A durable queue of process jobs in SQLite: jobs survive a crash of the
//! runtime.
//!
//! Life of a job:
//!
//! ```text
//! enqueue ──> queued ──claim──> running ──complete(ok)──> done
//!               ^                  │
//!               │                  ├─complete(failed), attempts < max ──┐
//!               └──────────────────┤                                    │
//!                 recover()        │ (runner died)          retry ──────┘
//!                                  └─complete(failed), attempts = max ──> failed
//!
//! cancel: queued ──> cancelled (at once; it never runs)
//!         running ── sets cancel_requested; the runner sees it, kills the
//!                    process, and complete(failed) ──> cancelled (no retry)
//! ```
//!
//! - `claim` moves jobs from `queued` to `running` inside one transaction
//!   (`BEGIN IMMEDIATE`, which takes SQLite's write lock up front), so two
//!   runners can never claim the same job.
//! - Each claimed job records the claiming process's id. `recover` finds jobs
//!   whose runner process no longer exists (it crashed or was killed) and
//!   puts them back in the queue.
//! - So a job can run more than once: if the runner dies after the job ran
//!   but before `complete` was saved, it runs again. That is "at-least-once"
//!   execution, the normal guarantee of job queues. Jobs should therefore be
//!   idempotent: running one twice must be harmless.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::process::Command;
use std::sync::Mutex;
use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use super::StoreResult;
pub use crate::exec::admission::Candidate;
use crate::exec::job::Priority;
use crate::isolation::cgroup::CgroupLimits;
use crate::isolation::process::ProcessLimits;

/// Separates arguments in the stored text. It can't appear in normal
/// command-line arguments.
const ARG_SEPARATOR: char = '\u{1f}';

/// A command to run, with its limits, in a form that can be stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessSpec {
    pub program: String,
    pub args: Vec<String>,
    pub limits: ProcessLimits,
}

impl ProcessSpec {
    pub fn new(program: impl Into<String>) -> Self {
        ProcessSpec {
            program: program.into(),
            args: Vec::new(),
            limits: ProcessLimits::default(),
        }
    }

    pub fn arg(mut self, arg: impl Into<String>) -> Self {
        self.args.push(arg.into());
        self
    }

    pub fn limits(mut self, limits: ProcessLimits) -> Self {
        self.limits = limits;
        self
    }

    pub fn command(&self) -> Command {
        let mut command = Command::new(&self.program);
        command.args(&self.args);
        command
    }
}

/// What every durable queue backend can do, so `run_queue` works with any.
pub trait JobQueue: Send + Sync {
    fn backend(&self) -> &'static str;
    /// Adds a job. Options: an idempotency key (see `enqueue_keyed`) and a
    /// delay before it may start.
    fn enqueue_with(
        &self,
        name: &str,
        spec: &ProcessSpec,
        options: EnqueueOptions,
    ) -> StoreResult<Enqueued>;
    /// Adds a job that may start right away.
    fn enqueue(&self, name: &str, spec: &ProcessSpec) -> StoreResult<i64> {
        Ok(self.enqueue_with(name, spec, EnqueueOptions::default())?.id)
    }
    /// Like `enqueue`, with an idempotency key: if a job with this key was
    /// already submitted, nothing is added and that job's id comes back with
    /// `created: false`. The database enforces it (a UNIQUE column), so it
    /// holds even when several services submit the same key at once.
    fn enqueue_keyed(
        &self,
        name: &str,
        spec: &ProcessSpec,
        key: Option<&str>,
    ) -> StoreResult<Enqueued> {
        let options = EnqueueOptions {
            key,
            ..Default::default()
        };
        self.enqueue_with(name, spec, options)
    }
    /// Up to `limit` queued jobs whose start time has come, oldest first, now
    /// owned by this runner.
    fn claim(&self, limit: usize) -> StoreResult<Vec<ClaimedJob>>;
    /// Like `claim`, but each candidate, in claim order, is offered to
    /// `fits` first and only taken if it says yes (resource-aware
    /// admission: see `exec::admission`). Atomic like `claim`.
    fn claim_fitting(
        &self,
        limit: usize,
        fits: &mut dyn FnMut(&Candidate) -> bool,
    ) -> StoreResult<Vec<ClaimedJob>>;
    /// `false` if this runner no longer owns the job (it was taken over).
    fn complete(&self, id: i64, error: Option<&str>) -> StoreResult<bool>;
    /// Puts back jobs whose runner is gone. Returns how many.
    fn recover(&self) -> StoreResult<usize>;
    /// Tells the queue this runner is still working on `ids`. Only needed by
    /// backends that use leases.
    fn heartbeat(&self, _ids: &[i64]) -> StoreResult<()> {
        Ok(())
    }
    /// How often `run_queue` should call `heartbeat`; `None` if never.
    fn heartbeat_interval(&self) -> Option<std::time::Duration> {
        None
    }
    /// Number of jobs per state, sorted by state.
    fn counts(&self) -> StoreResult<Vec<(String, u64)>>;
    /// Number of jobs waiting to run (state `queued`, delayed and blocked
    /// ones included).
    fn queued(&self) -> StoreResult<u64> {
        Ok(self
            .counts()?
            .into_iter()
            .find(|(state, _)| state == "queued")
            .map_or(0, |(_, n)| n))
    }
    /// Every job, oldest first.
    fn entries(&self) -> StoreResult<Vec<QueueEntry>> {
        self.list(&ListFilter::default())
    }
    /// Jobs matching `filter`: one state, at most `limit`, oldest or newest
    /// first, continuing after the id `after` (keyset paging: the next page
    /// starts from the last id seen, so it stays fast and doesn't shift when
    /// new jobs arrive).
    fn list(&self, filter: &ListFilter) -> StoreResult<Vec<QueueEntry>>;
    /// One job, if it exists.
    fn entry(&self, id: i64) -> StoreResult<Option<QueueEntry>>;
    /// Cancels a job: a queued one at once, a running one by asking its
    /// runner (which may be on another machine) to kill it.
    fn cancel(&self, id: i64) -> StoreResult<CancelOutcome>;
    /// Which of `ids` (jobs this runner is running) someone asked to cancel.
    fn cancel_requested(&self, ids: &[i64]) -> StoreResult<Vec<i64>>;
    /// Runs a failed or cancelled job again, as a new job (copied in one
    /// statement, so a job that changes meanwhile can't be half-copied). The
    /// old job stays as it was, so its error and output are kept. Its
    /// dependencies and idempotency key are not copied: the jobs it waited
    /// for have finished, and the key still means the old job.
    fn retry(&self, id: i64) -> StoreResult<RetryOutcome> {
        self.retry_keyed(id, None)
    }
    /// Like `retry`, with an idempotency key (as for `enqueue_keyed`): if a
    /// job with this key exists, nothing is added and its id comes back as
    /// `RetryOutcome::Existing`, so a client that repeats a retry it never
    /// got an answer for doesn't create a second copy.
    fn retry_keyed(&self, id: i64, key: Option<&str>) -> StoreResult<RetryOutcome>;
    /// Saves what the job's attempt printed and used. Only the runner that
    /// still owns the job may (the same fencing as `complete`): `false` if it
    /// was taken over meanwhile.
    fn record_output(&self, id: i64, output: &JobOutput) -> StoreResult<bool>;
    /// `complete_with` for several finished jobs, in order; one result per
    /// job. Backends where each commit waits for the disk save them in one
    /// transaction, so they share one wait.
    fn complete_many(&self, finished: &[Finished<'_>]) -> StoreResult<Vec<bool>> {
        finished
            .iter()
            .map(|f| self.complete_with(f.id, f.error, f.output))
            .collect()
    }
    /// `record_output` (if `output` is given) then `complete`, as one step
    /// where a backend can do it in one round trip.
    fn complete_with(
        &self,
        id: i64,
        error: Option<&str>,
        output: Option<&JobOutput>,
    ) -> StoreResult<bool> {
        if let Some(output) = output {
            self.record_output(id, output)?;
        }
        self.complete(id, error)
    }
    /// What the job's last finished attempt printed and used; `None` if no
    /// attempt has finished yet (or there is no such job).
    fn output(&self, id: i64) -> StoreResult<Option<JobOutput>>;
    /// Deletes jobs that finished more than `older_than` ago, except those a
    /// waiting or running job still depends on. Returns how many. Their
    /// idempotency keys become free again.
    fn purge_finished(&self, older_than: Duration) -> StoreResult<usize>;

    /// Saves a schedule: `job` (opaque JSON, the caller's job description)
    /// is due at `anchor_ms + k × every_ms` for k = 0, 1, 2… `anchor_ms`
    /// `None`: now, on the queue's clock.
    fn add_schedule(
        &self,
        name: &str,
        job: &str,
        every: Duration,
        anchor_ms: Option<i64>,
    ) -> StoreResult<Schedule>;
    /// Every schedule, oldest first.
    fn schedules(&self) -> StoreResult<Vec<Schedule>>;
    /// `false` if there was no such schedule.
    fn delete_schedule(&self, id: i64) -> StoreResult<bool>;
    /// Schedules with a due time (on the queue's clock) they haven't run
    /// yet, each with its latest such time. Missed earlier times are not
    /// returned: after an outage a schedule runs once, not once per miss.
    fn due_schedules(&self) -> StoreResult<Vec<(Schedule, i64)>>;
    /// Records that the run due at `due_ms` was queued. `false` if another
    /// runner already recorded it (or a later one).
    fn advance_schedule(&self, id: i64, due_ms: i64) -> StoreResult<bool>;
}

/// One finished attempt for `JobQueue::complete_many`.
#[derive(Debug, Clone, Copy)]
pub struct Finished<'a> {
    pub id: i64,
    /// `None`: it succeeded.
    pub error: Option<&'a str>,
    pub output: Option<&'a JobOutput>,
}

/// A recurring job: see `JobQueue::add_schedule`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Schedule {
    pub id: i64,
    pub name: String,
    /// The job to queue each time, as the caller gave it (JSON).
    pub job: String,
    pub every_ms: i64,
    pub anchor_ms: i64,
    /// The last due time a run was queued for.
    pub last_due_ms: Option<i64>,
}

/// Which jobs `JobQueue::list` returns. The default is every job, oldest
/// first.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ListFilter {
    pub state: Option<String>,
    pub limit: Option<usize>,
    pub newest_first: bool,
    /// Only jobs past this id, in the chosen order.
    pub after: Option<i64>,
}

/// What one attempt of a process job printed and used. Output is capped at
/// 64 KiB per stream when it is captured.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct JobOutput {
    pub stdout: String,
    pub stderr: String,
    /// Wall-clock time of the attempt.
    pub ran_ms: i64,
    /// CPU time the job's process used (user + system).
    pub cpu_ms: i64,
    /// Most RAM the process held at once.
    pub max_rss_bytes: i64,
}

/// What `JobQueue::enqueue_keyed` did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Enqueued {
    pub id: i64,
    /// `false`: the key was already used; `id` is that earlier job.
    pub created: bool,
}

/// What `JobQueue::cancel` did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CancelOutcome {
    /// It was still queued; now it is `cancelled` and will never run.
    Cancelled,
    /// It is running; its runner will kill it and mark it `cancelled`.
    Requested,
    /// It had already ended in this state (done, failed, cancelled).
    AlreadyFinished(String),
    NotFound,
}

impl CancelOutcome {
    /// Turns the state a cancel `UPDATE` returned (`None`: no row changed)
    /// into an outcome, looking the job up to tell the two "no change" cases
    /// apart.
    pub(crate) fn from_update(
        after: Option<String>,
        lookup: impl FnOnce() -> StoreResult<Option<QueueEntry>>,
    ) -> StoreResult<Self> {
        Ok(match after.as_deref() {
            Some("cancelled") => CancelOutcome::Cancelled,
            Some(_) => CancelOutcome::Requested,
            None => match lookup()? {
                Some(e) => CancelOutcome::AlreadyFinished(e.state),
                None => CancelOutcome::NotFound,
            },
        })
    }
}

/// What `JobQueue::retry` did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetryOutcome {
    /// A new job with the same name, program, arguments, limits and
    /// priority was queued; this is its id.
    Queued(i64),
    /// The idempotency key was used before: that job's id, nothing new.
    Existing(i64),
    /// The job is in this state (queued, running, done), so there is nothing
    /// to retry.
    NotRetryable(String),
    NotFound,
}

impl RetryOutcome {
    /// Like `CancelOutcome::from_update`: `None` means nothing was inserted.
    pub(crate) fn from_insert(
        new_id: Option<i64>,
        lookup: impl FnOnce() -> StoreResult<Option<QueueEntry>>,
    ) -> StoreResult<Self> {
        Ok(match new_id {
            Some(id) => RetryOutcome::Queued(id),
            None => match lookup()? {
                Some(e) => RetryOutcome::NotRetryable(e.state),
                None => RetryOutcome::NotFound,
            },
        })
    }
}

/// The states `JobQueue::retry` accepts.
pub(crate) const RETRYABLE: &str = "state IN ('failed', 'cancelled')";

/// A job handed out by `claim`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedJob {
    pub id: i64,
    pub name: String,
    pub spec: ProcessSpec,
    /// Including this one.
    pub attempt: u32,
}

/// One stored job, for inspection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueEntry {
    pub id: i64,
    pub name: String,
    pub state: String,
    pub attempts: u32,
    pub last_error: Option<String>,
    /// Earliest start, in Unix milliseconds; `None`: as soon as a worker is
    /// free.
    pub run_after_ms: Option<i64>,
    /// Jobs this one waits for, oldest first.
    pub after: Vec<i64>,
    pub priority: Priority,
    /// Concurrency group, if any.
    pub group: Option<String>,
}

/// Extra choices when submitting a job.
#[derive(Debug, Clone, Copy, Default)]
pub struct EnqueueOptions<'a> {
    /// Idempotency key; see `JobQueue::enqueue_keyed`.
    pub key: Option<&'a str>,
    /// Don't start the job before this much time has passed.
    pub delay: Option<Duration>,
    /// Jobs (by id) that must end `done` before this one may start. If one
    /// of them fails or is cancelled, this job fails too. They must exist:
    /// a job can only wait for older jobs, so there can be no cycles.
    pub after: &'a [i64],
    /// Earlier turn for higher priorities; see `PRIORITY_STEP_MS`.
    pub priority: Priority,
    /// Concurrency group; see `GroupLimits`.
    pub group: Option<&'a str>,
}

/// Milliseconds since the Unix epoch, on this machine's clock.
fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

const MIGRATIONS: &[&str] = &[
    // 1: the queue
    "CREATE TABLE jobs (
        id              INTEGER PRIMARY KEY,
        name            TEXT    NOT NULL,
        program         TEXT    NOT NULL,
        args            TEXT    NOT NULL,
        memory          INTEGER,
        cpu_seconds     INTEGER,
        wall_timeout_ms INTEGER,
        cg_memory_max   INTEGER,
        cg_cpu_percent  INTEGER,
        cg_max_pids     INTEGER,
        state           TEXT    NOT NULL DEFAULT 'queued'
                        CHECK (state IN ('queued', 'running', 'done', 'failed')),
        attempts        INTEGER NOT NULL DEFAULT 0,
        runner_pid      INTEGER,
        last_error      TEXT
    );
    CREATE INDEX jobs_by_state ON jobs(state, id);",
    // 2: cancellation. SQLite can't change a CHECK constraint in place, so
    // the table is rebuilt with the new state allowed, and the rows copied.
    "CREATE TABLE jobs_new (
        id               INTEGER PRIMARY KEY,
        name             TEXT    NOT NULL,
        program          TEXT    NOT NULL,
        args             TEXT    NOT NULL,
        memory           INTEGER,
        cpu_seconds      INTEGER,
        wall_timeout_ms  INTEGER,
        cg_memory_max    INTEGER,
        cg_cpu_percent   INTEGER,
        cg_max_pids      INTEGER,
        state            TEXT    NOT NULL DEFAULT 'queued'
                         CHECK (state IN ('queued', 'running', 'done', 'failed', 'cancelled')),
        attempts         INTEGER NOT NULL DEFAULT 0,
        runner_pid       INTEGER,
        last_error       TEXT,
        cancel_requested INTEGER NOT NULL DEFAULT 0
    );
    INSERT INTO jobs_new (id, name, program, args, memory, cpu_seconds, wall_timeout_ms,
                          cg_memory_max, cg_cpu_percent, cg_max_pids, state, attempts,
                          runner_pid, last_error)
        SELECT id, name, program, args, memory, cpu_seconds, wall_timeout_ms,
               cg_memory_max, cg_cpu_percent, cg_max_pids, state, attempts,
               runner_pid, last_error
        FROM jobs;
    DROP TABLE jobs;
    ALTER TABLE jobs_new RENAME TO jobs;
    CREATE INDEX jobs_by_state ON jobs(state, id);",
    // 3: idempotency keys. A UNIQUE index lets the database itself refuse a
    // second job with the same key; NULLs (no key) never collide.
    "ALTER TABLE jobs ADD COLUMN idem_key TEXT;
    CREATE UNIQUE INDEX jobs_by_key ON jobs(idem_key);",
    // 4: delayed jobs (Unix milliseconds; NULL means no delay)
    "ALTER TABLE jobs ADD COLUMN run_after INTEGER;",
    // 5: dependencies. One row per (job, a job it waits for).
    "CREATE TABLE job_deps (
        job_id INTEGER NOT NULL REFERENCES jobs(id),
        dep_id INTEGER NOT NULL REFERENCES jobs(id),
        PRIMARY KEY (job_id, dep_id)
    );
    CREATE INDEX job_deps_by_dep ON job_deps(dep_id);",
    // 6: what the last attempt printed and used
    "ALTER TABLE jobs ADD COLUMN stdout TEXT;
    ALTER TABLE jobs ADD COLUMN stderr TEXT;
    ALTER TABLE jobs ADD COLUMN ran_ms INTEGER;
    ALTER TABLE jobs ADD COLUMN cpu_ms INTEGER;
    ALTER TABLE jobs ADD COLUMN max_rss_bytes INTEGER;",
    // 7: when a job finished (Unix ms), for retention. A trigger sets it on
    // every path into a final state, so no code path can forget it. Jobs
    // already finished count as finished now: they get the full retention.
    "ALTER TABLE jobs ADD COLUMN finished_at INTEGER;
    UPDATE jobs SET finished_at = CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)
     WHERE state IN ('done', 'failed', 'cancelled');
    CREATE INDEX jobs_by_finish ON jobs(finished_at);
    CREATE TRIGGER jobs_finished_at AFTER UPDATE OF state ON jobs
    WHEN NEW.state IN ('done', 'failed', 'cancelled') AND OLD.state IS NOT NEW.state
    BEGIN
        UPDATE jobs SET finished_at = CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)
         WHERE id = NEW.id;
    END;",
    // 8: priorities. Jobs are claimed in order of queued_ms - priority * 30 s
    // (see PRIORITY_STEP_MS). Jobs from before this migration get 0: they
    // keep their place, ahead of everything new.
    "ALTER TABLE jobs ADD COLUMN priority INTEGER NOT NULL DEFAULT 1;
    ALTER TABLE jobs ADD COLUMN queued_ms INTEGER NOT NULL DEFAULT 0;
    CREATE INDEX jobs_by_turn ON jobs(state, (queued_ms - priority * 30000), id);",
    // 9: concurrency groups (see `GroupLimits`).
    "ALTER TABLE jobs ADD COLUMN grp TEXT;",
    // 10: schedules (see `JobQueue::add_schedule`).
    "CREATE TABLE schedules (
        id          INTEGER PRIMARY KEY,
        name        TEXT    NOT NULL,
        job         TEXT    NOT NULL,
        every_ms    INTEGER NOT NULL CHECK (every_ms > 0),
        anchor_ms   INTEGER NOT NULL,
        last_due_ms INTEGER
    );",
];

/// The latest due time at or before `now` of a schedule (SQL, the same on
/// both backends: integer division rounds down for times after the
/// anchor, the only ones used).
pub(crate) const LATEST_DUE: &str = "anchor_ms + ((NOW - anchor_ms) / every_ms) * every_ms";

/// Schedule columns, in `Schedule` field order.
pub(crate) const SCHEDULE_COLUMNS: &str = "id, name, job, every_ms, anchor_ms, last_due_ms";

/// How many jobs of each group may run at once, across every runner that
/// uses the queue with the same limits. A job names its group when it is
/// submitted; the limits belong to whoever runs the queue (`raed --group
/// gpu=1`), so a client can't raise them. A runner that doesn't know a
/// job's group leaves the job for one that does.
pub type GroupLimits = BTreeMap<String, u32>;

/// A queued job a claim may pick.
pub(crate) struct Waiting {
    pub id: i64,
    pub group: Option<String>,
    pub name: String,
    pub queued_ms: i64,
}

/// Of `candidates` (in claim order), the ones that start, at most `limit`:
/// each must belong to no group or to one with `room` left (its limit minus
/// its running jobs), and, if `fits` is given, be accepted by it (resource-
/// aware admission). A candidate refused by `fits` uses no group slot. The
/// rest stay queued.
pub(crate) fn pick(
    candidates: &[Waiting],
    mut room: HashMap<String, i64>,
    mut fits: Option<&mut dyn FnMut(&Candidate) -> bool>,
    limit: usize,
    now_ms: i64,
) -> Vec<i64> {
    let mut chosen = Vec::new();
    for c in candidates {
        if chosen.len() == limit {
            break;
        }
        if let Some(g) = &c.group
            && room.get(g).is_none_or(|left| *left <= 0)
        {
            continue;
        }
        if let Some(fits) = fits.as_mut() {
            let waited = Duration::from_millis(now_ms.saturating_sub(c.queued_ms).max(0) as u64);
            if !fits(&Candidate {
                name: &c.name,
                waited,
            }) {
                continue;
            }
        }
        if let Some(left) = c.group.as_ref().and_then(|g| room.get_mut(g)) {
            *left -= 1;
        }
        chosen.push(c.id);
    }
    chosen
}

/// How many candidates a claim reads. With admission, more than it may
/// take: some won't fit, and jobs further back might.
pub(crate) fn candidate_window(limit: usize, admission: bool) -> usize {
    if admission {
        (limit * 4).max(64)
    } else {
        limit
    }
}

/// Room per group: its limit minus `running` (group, jobs running).
pub(crate) fn room(limits: &GroupLimits, running: &[(String, i64)]) -> HashMap<String, i64> {
    limits
        .iter()
        .map(|(g, &max)| {
            let busy = running.iter().find(|(r, _)| r == g).map_or(0, |(_, n)| *n);
            (g.clone(), i64::from(max) - busy)
        })
        .collect()
}

/// How much head start one priority level gives: a high-priority job is
/// claimed before normal ones submitted up to 30 s earlier, and before low
/// ones submitted up to 60 s earlier. Because the order is a fixed key
/// (submit time minus a head start), a low-priority job is never starved:
/// anything submitted long enough after it sorts behind it. The SQL in both
/// queues writes this number out as 30000.
pub const PRIORITY_STEP_MS: i64 = 30_000;

pub(crate) fn priority_from_i64(v: i64) -> Priority {
    match v {
        0 => Priority::Low,
        2 => Priority::High,
        _ => Priority::Normal,
    }
}

/// Finished jobs that may be deleted: finished before the cutoff, and not
/// needed by a job still waiting or running (deleting a failed job its
/// dependent waits on would let the dependent run).
const PURGEABLE: &str = "
    SELECT id FROM jobs j
     WHERE j.state IN ('done', 'failed', 'cancelled') AND j.finished_at < ?1
       AND NOT EXISTS (SELECT 1 FROM job_deps d JOIN jobs w ON w.id = d.job_id
                        WHERE d.dep_id = j.id AND w.state IN ('queued', 'running'))";

/// SQL that fails every queued job waiting for a job that ended `failed` or
/// `cancelled`, naming the first such job. The same on both backends except
/// the table name (`jobs` here, `queue_jobs` in PostgreSQL).
pub(crate) fn dependency_failed_sql(jobs: &str) -> String {
    format!(
        "UPDATE {jobs} SET state = 'failed',
            last_error = 'job ' || (SELECT min(d.dep_id) FROM job_deps d
                                    JOIN {jobs} p ON p.id = d.dep_id
                                    WHERE d.job_id = {jobs}.id
                                      AND p.state IN ('failed', 'cancelled'))
                         || ' it depends on did not succeed'
        WHERE state = 'queued'
          AND EXISTS (SELECT 1 FROM job_deps d JOIN {jobs} p ON p.id = d.dep_id
                      WHERE d.job_id = {jobs}.id AND p.state IN ('failed', 'cancelled'))"
    )
}

/// `job id -> the jobs it waits for`, for every job that waits for any.
pub(crate) fn group_deps(pairs: impl IntoIterator<Item = (i64, i64)>) -> HashMap<i64, Vec<i64>> {
    let mut deps: HashMap<i64, Vec<i64>> = HashMap::new();
    for (job, dep) in pairs {
        deps.entry(job).or_default().push(dep);
    }
    for list in deps.values_mut() {
        list.sort_unstable();
    }
    deps
}

pub struct DurableQueue {
    conn: Mutex<Connection>,
    max_attempts: u32,
    backoff: Backoff,
    groups: GroupLimits,
}

/// How long a failed job waits before its next try.
///
/// After failure number n the job waits between d/2 and d, where
/// d = min(base × 2^(n−1), cap). Doubling (exponential backoff) gives a
/// broken dependency room to recover instead of being hammered; the random-
/// looking part (jitter, derived from the job id) spreads jobs that failed
/// together so they don't all come back at the same instant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Backoff {
    pub base: Duration,
    pub cap: Duration,
}

impl Backoff {
    /// Retry at once (the default).
    pub const NONE: Backoff = Backoff {
        base: Duration::ZERO,
        cap: Duration::ZERO,
    };

    /// Exponential backoff from `base`, never more than five minutes.
    pub fn exponential(base: Duration) -> Backoff {
        Backoff {
            base,
            cap: Duration::from_secs(300),
        }
    }

    /// The longest wait after failure number `attempts` (d above).
    pub fn max_wait(&self, attempts: u32) -> Duration {
        let factor = 1u32 << attempts.saturating_sub(1).min(20);
        self.base.saturating_mul(factor).min(self.cap)
    }

    fn base_ms(&self) -> i64 {
        self.base.as_millis() as i64
    }

    fn cap_ms(&self) -> i64 {
        self.cap.as_millis() as i64
    }
}

impl Default for Backoff {
    fn default() -> Self {
        Backoff::NONE
    }
}

/// Whether a process with this id exists. `kill` with signal 0 checks
/// without sending anything. (Process ids are reused eventually, so a very
/// old dead runner's id could belong to a new, unrelated process; a real
/// system would also store the process start time.)
fn process_alive(pid: i64) -> bool {
    // SAFETY: signal 0 only checks permissions and existence.
    let r = unsafe { libc::kill(pid as libc::pid_t, 0) };
    r == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

fn schedule_from_row(r: &rusqlite::Row) -> rusqlite::Result<Schedule> {
    Ok(Schedule {
        id: r.get(0)?,
        name: r.get(1)?,
        job: r.get(2)?,
        every_ms: r.get(3)?,
        anchor_ms: r.get(4)?,
        last_due_ms: r.get(5)?,
    })
}

fn opt_u64(v: Option<u64>) -> Option<i64> {
    v.map(|v| v as i64)
}

impl DurableQueue {
    /// Opens (or creates) the queue file. A job that fails is tried up to
    /// `max_attempts` times in total.
    pub fn open(path: impl AsRef<Path>, max_attempts: u32) -> StoreResult<Self> {
        assert!(max_attempts >= 1);
        let mut conn = Connection::open(path)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        // Several runners may use the file: wait for the write lock instead
        // of failing at once.
        conn.busy_timeout(Duration::from_secs(10))?;
        let version: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        for (i, sql) in MIGRATIONS.iter().enumerate().skip(version as usize) {
            tx.execute_batch(sql)?;
            tx.pragma_update(None, "user_version", i as i64 + 1)?;
        }
        tx.commit()?;
        Ok(DurableQueue {
            conn: Mutex::new(conn),
            max_attempts,
            backoff: Backoff::NONE,
            groups: GroupLimits::new(),
        })
    }

    /// Makes failed jobs wait before they are retried.
    pub fn with_backoff(mut self, backoff: Backoff) -> Self {
        self.backoff = backoff;
        self
    }

    /// Limits how many jobs of each group run at once (see `GroupLimits`).
    pub fn with_groups(mut self, groups: GroupLimits) -> Self {
        self.groups = groups;
        self
    }

    /// The ids `claim_for` may take when this runner has groups. Only
    /// ungrouped jobs and groups with room are candidates, so a full group's
    /// waiting jobs can't fill every candidate slot and stop everything else;
    /// then each group gets at most its room from the batch. The counts are
    /// exact: the caller's transaction holds the write lock.
    fn choose_ids(
        &self,
        tx: &rusqlite::Transaction,
        limit: i64,
        now: i64,
        fits: Option<&mut dyn FnMut(&Candidate) -> bool>,
    ) -> StoreResult<Vec<i64>> {
        let running: Vec<(String, i64)> = {
            let mut stmt = tx.prepare(
                "SELECT grp, COUNT(*) FROM jobs
                  WHERE state = 'running' AND grp IS NOT NULL GROUP BY grp",
            )?;
            let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
            rows.collect::<Result<_, _>>()?
        };
        let room = room(&self.groups, &running);
        let open: Vec<&String> = room
            .iter()
            .filter(|(_, n)| **n > 0)
            .map(|(g, _)| g)
            .collect();
        let window = candidate_window(limit as usize, fits.is_some()) as i64;
        let candidates: Vec<Waiting> = {
            let mut stmt = tx.prepare(
                "SELECT id, grp, name, queued_ms FROM jobs
                  WHERE state = 'queued' AND (run_after IS NULL OR run_after <= ?2)
                    AND NOT EXISTS (SELECT 1 FROM job_deps d
                                    JOIN jobs p ON p.id = d.dep_id
                                    WHERE d.job_id = jobs.id AND p.state <> 'done')
                    AND (grp IS NULL OR grp IN (SELECT value FROM json_each(?3)))
                  ORDER BY queued_ms - priority * 30000, id LIMIT ?1",
            )?;
            let rows =
                stmt.query_map(params![window, now, serde_json::to_string(&open)?], |r| {
                    Ok(Waiting {
                        id: r.get(0)?,
                        group: r.get(1)?,
                        name: r.get(2)?,
                        queued_ms: r.get(3)?,
                    })
                })?;
            rows.collect::<Result<_, _>>()?
        };
        Ok(pick(&candidates, room, fits, limit as usize, now))
    }

    pub fn enqueue(&self, name: &str, spec: &ProcessSpec) -> StoreResult<i64> {
        Ok(self.enqueue_keyed(name, spec, None)?.id)
    }

    /// See `JobQueue::enqueue_keyed`.
    pub fn enqueue_keyed(
        &self,
        name: &str,
        spec: &ProcessSpec,
        key: Option<&str>,
    ) -> StoreResult<Enqueued> {
        self.enqueue_with(
            name,
            spec,
            EnqueueOptions {
                key,
                ..Default::default()
            },
        )
    }

    /// See `JobQueue::enqueue_with`. The start time uses this machine's
    /// clock, which is fine: an SQLite queue lives on one machine.
    pub fn enqueue_with(
        &self,
        name: &str,
        spec: &ProcessSpec,
        options: EnqueueOptions,
    ) -> StoreResult<Enqueued> {
        let EnqueueOptions {
            key,
            delay,
            after,
            priority,
            group,
        } = options;
        let run_after = delay.map(|d| now_ms() + d.as_millis() as i64);
        let args: String = spec
            .args
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join(&ARG_SEPARATOR.to_string());
        let l = &spec.limits;
        let mut conn = self.conn.lock().unwrap();
        // The job and its dependencies are saved together or not at all.
        let tx = conn.transaction()?;
        // ON CONFLICT DO NOTHING: a key already in the table inserts nothing
        // and returns no row, instead of failing.
        // prepare_cached: compiled once per connection, not on every call
        // (the parser showed in `perf` under load; see scripts/load.sh).
        let inserted = tx
            .prepare_cached(
                "INSERT INTO jobs (name, program, args, memory, cpu_seconds, wall_timeout_ms,
                               cg_memory_max, cg_cpu_percent, cg_max_pids, idem_key, run_after,
                               priority, queued_ms, grp)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
             ON CONFLICT (idem_key) DO NOTHING
             RETURNING id",
            )?
            .query_row(
                params![
                    name,
                    spec.program,
                    args,
                    opt_u64(l.memory),
                    opt_u64(l.cpu_seconds),
                    l.wall_timeout.map(|d| d.as_millis() as i64),
                    opt_u64(l.cgroup.memory_max),
                    l.cgroup.cpu_percent.map(i64::from),
                    opt_u64(l.cgroup.max_pids),
                    key,
                    run_after,
                    priority as i64,
                    now_ms(),
                    group,
                ],
                |r| r.get::<_, i64>(0),
            );
        let done = match inserted {
            Ok(id) => {
                for dep in after {
                    tx.prepare_cached(
                        "INSERT OR IGNORE INTO job_deps (job_id, dep_id) VALUES (?1, ?2)",
                    )?
                    .execute(params![id, dep])?;
                }
                Enqueued { id, created: true }
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                let id = tx.query_row("SELECT id FROM jobs WHERE idem_key = ?1", [key], |r| {
                    r.get(0)
                })?;
                Enqueued { id, created: false }
            }
            Err(e) => return Err(e.into()),
        };
        tx.commit()?;
        Ok(done)
    }

    /// Claims up to `limit` queued jobs, oldest first, for this process.
    pub fn claim(&self, limit: usize) -> StoreResult<Vec<ClaimedJob>> {
        self.claim_for(limit, std::process::id() as i64)
    }

    /// Like `claim`, recording `runner_pid` as the claiming process. Lets
    /// tests act as a runner that has since died.
    pub fn claim_for(&self, limit: usize, runner_pid: i64) -> StoreResult<Vec<ClaimedJob>> {
        self.claim_inner(limit, runner_pid, None)
    }

    fn claim_inner(
        &self,
        limit: usize,
        runner_pid: i64,
        fits: Option<&mut dyn FnMut(&Candidate) -> bool>,
    ) -> StoreResult<Vec<ClaimedJob>> {
        let mut conn = self.conn.lock().unwrap();
        // IMMEDIATE: take the write lock before reading, so no other runner
        // can claim the same rows between our SELECT and UPDATE.
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        // A job waiting for one that failed or was cancelled can never run:
        // fail it now. A chain fails one link per claim, a moment apart.
        tx.prepare_cached(&dependency_failed_sql("jobs"))?
            .execute([])?;
        // Which jobs: picked inside the UPDATE when this runner has no
        // groups (the common case: one statement; jobs of any group are left
        // for a runner that knows it), or chosen by `admit_grouped` first.
        // `cargo bench --bench claim` shows both paths within noise of each
        // other (about 2,600 jobs/s here); the single statement is simply
        // less work. (A first end-to-end run suggested 12 %; repeated,
        // interleaved runs didn't confirm it.)
        let (limit, now) = (limit as i64, now_ms());
        let chosen: String;
        let (ids, params): (&str, Vec<&dyn rusqlite::ToSql>) =
            if self.groups.is_empty() && fits.is_none() {
                (
                    "SELECT id FROM jobs
                  WHERE state = 'queued' AND (run_after IS NULL OR run_after <= ?3)
                    AND grp IS NULL
                    AND NOT EXISTS (SELECT 1 FROM job_deps d
                                    JOIN jobs p ON p.id = d.dep_id
                                    WHERE d.job_id = jobs.id AND p.state <> 'done')
                  ORDER BY queued_ms - priority * 30000, id LIMIT ?2",
                    vec![&runner_pid, &limit, &now],
                )
            } else {
                chosen = serde_json::to_string(&self.choose_ids(&tx, limit, now, fits)?)?;
                (
                    "SELECT value FROM json_each(?2)",
                    vec![&runner_pid, &chosen],
                )
            };
        let claimed = {
            // Cached by its text: one of two texts, so both stay compiled.
            let mut stmt = tx.prepare_cached(&format!(
                "UPDATE jobs SET state = 'running', attempts = attempts + 1, runner_pid = ?1
                 WHERE id IN ({ids})
                 RETURNING id, name, program, args, memory, cpu_seconds, wall_timeout_ms,
                           cg_memory_max, cg_cpu_percent, cg_max_pids, attempts"
            ))?;
            let rows = stmt.query_map(params.as_slice(), |r| {
                let args: String = r.get(3)?;
                let u = |v: Option<i64>| v.map(|v| v as u64);
                Ok(ClaimedJob {
                    id: r.get(0)?,
                    name: r.get(1)?,
                    spec: ProcessSpec {
                        program: r.get(2)?,
                        args: if args.is_empty() {
                            Vec::new()
                        } else {
                            args.split(ARG_SEPARATOR).map(str::to_string).collect()
                        },
                        limits: ProcessLimits {
                            memory: u(r.get(4)?),
                            cpu_seconds: u(r.get(5)?),
                            wall_timeout: r
                                .get::<_, Option<i64>>(6)?
                                .map(|ms| Duration::from_millis(ms as u64)),
                            cgroup: CgroupLimits {
                                memory_max: u(r.get(7)?),
                                cpu_percent: r.get::<_, Option<i64>>(8)?.map(|v| v as u32),
                                max_pids: u(r.get(9)?),
                            },
                        },
                    },
                    attempt: r.get::<_, i64>(10)? as u32,
                })
            })?;
            rows.collect::<Result<Vec<_>, _>>()?
        };
        tx.commit()?;
        let mut claimed = claimed;
        // RETURNING doesn't promise an order.
        claimed.sort_by_key(|j| j.id);
        Ok(claimed)
    }

    /// Records how a claimed job ended. A failure is retried (back to
    /// `queued`) until `max_attempts` attempts were made, then `failed`.
    ///
    /// A failed job that someone asked to cancel ends as `cancelled` instead.
    ///
    /// Only counts if this process still holds the job: returns `false` if
    /// the job was recovered and handed to someone else meanwhile (fencing).
    pub fn complete(&self, id: i64, error: Option<&str>) -> StoreResult<bool> {
        let conn = self.conn.lock().unwrap();
        let me = std::process::id() as i64;
        let changed = match error {
            None => conn
                .prepare_cached(
                    "UPDATE jobs SET state = 'done', runner_pid = NULL, last_error = NULL
                     WHERE id = ?1 AND state = 'running' AND runner_pid = ?2",
                )?
                .execute(params![id, me])?,
            // A retry waits: d = min(base << (attempts - 1), cap), then
            // d/2 plus a jitter in 0..=d/2 derived from the id (see Backoff).
            // With no backoff, d = 0 and the job is due at once.
            Some(e) => conn
                .prepare_cached(
                    "UPDATE jobs SET runner_pid = NULL, last_error = ?3,
                    run_after = CASE
                        WHEN NOT cancel_requested AND attempts < ?4
                        THEN ?5 + min(?6 << min(attempts - 1, 20), ?7) / 2
                             + (id * 7919 + attempts * 104729)
                               % (min(?6 << min(attempts - 1, 20), ?7) / 2 + 1)
                        ELSE run_after END,
                    state = CASE WHEN cancel_requested THEN 'cancelled'
                                 WHEN attempts >= ?4 THEN 'failed'
                                 ELSE 'queued' END
                 WHERE id = ?1 AND state = 'running' AND runner_pid = ?2",
                )?
                .execute(params![
                    id,
                    me,
                    e,
                    self.max_attempts,
                    now_ms(),
                    self.backoff.base_ms(),
                    self.backoff.cap_ms()
                ])?,
        };
        Ok(changed == 1)
    }

    /// Puts back jobs whose runner process is gone (crashed, killed). Run it
    /// when a runner starts. Returns how many jobs were recovered. A job that
    /// already used all its attempts is marked failed instead.
    pub fn recover(&self) -> StoreResult<usize> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let orphans: Vec<(i64, i64)> = {
            let mut stmt = tx.prepare("SELECT id, runner_pid FROM jobs WHERE state = 'running'")?;
            let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
            rows.collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .filter(|(_, pid)| !process_alive(*pid))
                .collect()
        };
        for (id, pid) in &orphans {
            tx.execute(
                "UPDATE jobs SET runner_pid = NULL,
                    last_error = 'runner ' || ?2 || ' died while running it',
                    state = CASE WHEN cancel_requested THEN 'cancelled'
                                 WHEN attempts >= ?3 THEN 'failed'
                                 ELSE 'queued' END
                 WHERE id = ?1",
                params![id, pid, self.max_attempts],
            )?;
        }
        tx.commit()?;
        Ok(orphans.len())
    }

    /// See `JobQueue::cancel`. One `UPDATE`, so it can't race with a claim:
    /// the job is either still queued (cancelled now) or already running
    /// (flagged for its runner).
    pub fn cancel(&self, id: i64) -> StoreResult<CancelOutcome> {
        let after: Option<String> = {
            let conn = self.conn.lock().unwrap();
            // In SET, `state` is the value before this update.
            let row = conn.query_row(
                "UPDATE jobs SET
                    last_error = CASE WHEN state = 'queued' THEN 'cancelled before it ran'
                                      ELSE last_error END,
                    state = CASE WHEN state = 'queued' THEN 'cancelled' ELSE state END,
                    cancel_requested = 1
                 WHERE id = ?1 AND state IN ('queued', 'running')
                 RETURNING state",
                [id],
                |r| r.get(0),
            );
            match row {
                Ok(state) => Some(state),
                Err(rusqlite::Error::QueryReturnedNoRows) => None,
                Err(e) => return Err(e.into()),
            }
        };
        CancelOutcome::from_update(after, || JobQueue::entry(self, id))
    }

    /// See `JobQueue::cancel_requested`.
    pub fn cancel_requested(&self, ids: &[i64]) -> StoreResult<Vec<i64>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT id FROM jobs
             WHERE state = 'running' AND cancel_requested AND runner_pid = ?1",
        )?;
        let flagged = stmt.query_map([std::process::id() as i64], |r| r.get::<_, i64>(0))?;
        let flagged: Vec<i64> = flagged.collect::<Result<_, _>>()?;
        Ok(flagged.into_iter().filter(|id| ids.contains(id)).collect())
    }

    /// Number of jobs per state, sorted by state.
    pub fn counts(&self) -> StoreResult<Vec<(String, u64)>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt =
            conn.prepare("SELECT state, COUNT(*) FROM jobs GROUP BY state ORDER BY state")?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get::<_, i64>(1)? as u64)))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    pub fn entries(&self) -> StoreResult<Vec<QueueEntry>> {
        self.list(&ListFilter::default())
    }

    /// See `JobQueue::list`.
    pub fn list(&self, f: &ListFilter) -> StoreResult<Vec<QueueEntry>> {
        let conn = self.conn.lock().unwrap();
        // The direction and the cursor's comparison are chosen from a fixed
        // pair, never from user text, so formatting them in is safe.
        let (order, cursor) = if f.newest_first {
            ("DESC", "id < ?2")
        } else {
            ("ASC", "id > ?2")
        };
        let mut stmt = conn.prepare(&format!(
            "SELECT id, name, state, attempts, last_error, run_after, priority, grp FROM jobs
             WHERE (?1 IS NULL OR state = ?1) AND (?2 IS NULL OR {cursor})
             ORDER BY id {order} LIMIT ?3"
        ))?;
        let limit = f.limit.map_or(-1, |l| l as i64); // -1: no limit in SQLite
        let rows = stmt.query_map(params![f.state, f.after, limit], |r| {
            Ok(QueueEntry {
                id: r.get(0)?,
                name: r.get(1)?,
                state: r.get(2)?,
                attempts: r.get::<_, i64>(3)? as u32,
                last_error: r.get(4)?,
                run_after_ms: r.get(5)?,
                priority: priority_from_i64(r.get(6)?),
                group: r.get(7)?,
                after: Vec::new(),
            })
        })?;
        let mut entries: Vec<QueueEntry> = rows.collect::<Result<_, _>>()?;
        let (Some(lo), Some(hi)) = (
            entries.iter().map(|e| e.id).min(),
            entries.iter().map(|e| e.id).max(),
        ) else {
            return Ok(entries);
        };
        // Only the dependencies of the jobs on this page.
        let mut deps = {
            let mut stmt =
                conn.prepare("SELECT job_id, dep_id FROM job_deps WHERE job_id BETWEEN ?1 AND ?2")?;
            let pairs = stmt.query_map([lo, hi], |r| Ok((r.get(0)?, r.get(1)?)))?;
            group_deps(pairs.collect::<Result<Vec<_>, _>>()?)
        };
        for e in &mut entries {
            e.after = deps.remove(&e.id).unwrap_or_default();
        }
        Ok(entries)
    }
}

/// The SQLite queue: one machine, runners identified by process id.
impl JobQueue for DurableQueue {
    fn backend(&self) -> &'static str {
        "sqlite"
    }
    fn enqueue_with(
        &self,
        name: &str,
        spec: &ProcessSpec,
        options: EnqueueOptions,
    ) -> StoreResult<Enqueued> {
        DurableQueue::enqueue_with(self, name, spec, options)
    }
    fn claim(&self, limit: usize) -> StoreResult<Vec<ClaimedJob>> {
        DurableQueue::claim(self, limit)
    }
    fn claim_fitting(
        &self,
        limit: usize,
        fits: &mut dyn FnMut(&Candidate) -> bool,
    ) -> StoreResult<Vec<ClaimedJob>> {
        self.claim_inner(limit, std::process::id() as i64, Some(fits))
    }
    fn complete(&self, id: i64, error: Option<&str>) -> StoreResult<bool> {
        DurableQueue::complete(self, id, error)
    }
    fn recover(&self) -> StoreResult<usize> {
        DurableQueue::recover(self)
    }
    fn counts(&self) -> StoreResult<Vec<(String, u64)>> {
        DurableQueue::counts(self)
    }
    /// Counted on the `(state, id)` index, without reading the jobs.
    fn queued(&self) -> StoreResult<u64> {
        let conn = self.conn.lock().unwrap();
        let n: i64 = conn.query_row(
            "SELECT COUNT(*) FROM jobs WHERE state = 'queued'",
            [],
            |r| r.get(0),
        )?;
        Ok(n as u64)
    }
    fn list(&self, filter: &ListFilter) -> StoreResult<Vec<QueueEntry>> {
        DurableQueue::list(self, filter)
    }
    fn purge_finished(&self, older_than: Duration) -> StoreResult<usize> {
        let cutoff = now_ms() - older_than.as_millis() as i64;
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let ids: Vec<i64> = {
            let mut stmt = tx.prepare(PURGEABLE)?;
            let rows = stmt.query_map([cutoff], |r| r.get(0))?;
            rows.collect::<Result<_, _>>()?
        };
        for id in &ids {
            tx.execute(
                "DELETE FROM job_deps WHERE job_id = ?1 OR dep_id = ?1",
                [id],
            )?;
            tx.execute("DELETE FROM jobs WHERE id = ?1", [id])?;
        }
        tx.commit()?;
        Ok(ids.len())
    }
    fn add_schedule(
        &self,
        name: &str,
        job: &str,
        every: Duration,
        anchor_ms: Option<i64>,
    ) -> StoreResult<Schedule> {
        let conn = self.conn.lock().unwrap();
        Ok(conn.query_row(
            &format!(
                "INSERT INTO schedules (name, job, every_ms, anchor_ms) VALUES (?1, ?2, ?3, ?4)
                 RETURNING {SCHEDULE_COLUMNS}"
            ),
            params![
                name,
                job,
                every.as_millis() as i64,
                anchor_ms.unwrap_or_else(now_ms)
            ],
            schedule_from_row,
        )?)
    }
    fn schedules(&self) -> StoreResult<Vec<Schedule>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(&format!(
            "SELECT {SCHEDULE_COLUMNS} FROM schedules ORDER BY id"
        ))?;
        let rows = stmt.query_map([], schedule_from_row)?;
        Ok(rows.collect::<Result<_, _>>()?)
    }
    fn delete_schedule(&self, id: i64) -> StoreResult<bool> {
        let conn = self.conn.lock().unwrap();
        Ok(conn.execute("DELETE FROM schedules WHERE id = ?1", [id])? == 1)
    }
    fn due_schedules(&self) -> StoreResult<Vec<(Schedule, i64)>> {
        let conn = self.conn.lock().unwrap();
        let due = LATEST_DUE.replace("NOW", "?1");
        let mut stmt = conn.prepare(&format!(
            "SELECT {SCHEDULE_COLUMNS}, {due} FROM schedules
              WHERE ?1 >= anchor_ms AND (last_due_ms IS NULL OR {due} > last_due_ms)
              ORDER BY id"
        ))?;
        let rows = stmt.query_map([now_ms()], |r| Ok((schedule_from_row(r)?, r.get(6)?)))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }
    fn advance_schedule(&self, id: i64, due_ms: i64) -> StoreResult<bool> {
        let conn = self.conn.lock().unwrap();
        let changed = conn.execute(
            "UPDATE schedules SET last_due_ms = ?2
              WHERE id = ?1 AND (last_due_ms IS NULL OR last_due_ms < ?2)",
            [id, due_ms],
        )?;
        Ok(changed == 1)
    }
    fn cancel(&self, id: i64) -> StoreResult<CancelOutcome> {
        DurableQueue::cancel(self, id)
    }
    fn cancel_requested(&self, ids: &[i64]) -> StoreResult<Vec<i64>> {
        DurableQueue::cancel_requested(self, ids)
    }
    fn retry_keyed(&self, id: i64, key: Option<&str>) -> StoreResult<RetryOutcome> {
        let (new_id, existing) = {
            let conn = self.conn.lock().unwrap();
            let new_id = conn
                .query_row(
                    &format!(
                        "INSERT INTO jobs (name, program, args, memory, cpu_seconds,
                                           wall_timeout_ms, cg_memory_max, cg_cpu_percent,
                                           cg_max_pids, priority, grp, queued_ms, idem_key)
                         SELECT name, program, args, memory, cpu_seconds, wall_timeout_ms,
                                cg_memory_max, cg_cpu_percent, cg_max_pids, priority, grp, ?2, ?3
                           FROM jobs WHERE id = ?1 AND {RETRYABLE}
                         ON CONFLICT (idem_key) DO NOTHING
                         RETURNING id"
                    ),
                    params![id, now_ms(), key],
                    |r| r.get::<_, i64>(0),
                )
                .optional()?;
            let existing = match (new_id, key) {
                (None, Some(key)) => conn
                    .query_row("SELECT id FROM jobs WHERE idem_key = ?1", [key], |r| {
                        r.get::<_, i64>(0)
                    })
                    .optional()?,
                _ => None,
            };
            (new_id, existing)
        };
        match existing {
            Some(job) => Ok(RetryOutcome::Existing(job)),
            None => RetryOutcome::from_insert(new_id, || JobQueue::entry(self, id)),
        }
    }
    fn record_output(&self, id: i64, o: &JobOutput) -> StoreResult<bool> {
        let changed = self.conn.lock().unwrap().execute(
            "UPDATE jobs SET stdout = ?2, stderr = ?3, ran_ms = ?4, cpu_ms = ?5, max_rss_bytes = ?6
             WHERE id = ?1 AND state = 'running' AND runner_pid = ?7",
            params![
                id,
                o.stdout,
                o.stderr,
                o.ran_ms,
                o.cpu_ms,
                o.max_rss_bytes,
                std::process::id() as i64
            ],
        )?;
        Ok(changed == 1)
    }
    fn output(&self, id: i64) -> StoreResult<Option<JobOutput>> {
        let conn = self.conn.lock().unwrap();
        let row = conn.query_row(
            "SELECT stdout, stderr, ran_ms, cpu_ms, max_rss_bytes FROM jobs
             WHERE id = ?1 AND ran_ms IS NOT NULL",
            [id],
            |r| {
                Ok(JobOutput {
                    stdout: r.get::<_, Option<String>>(0)?.unwrap_or_default(),
                    stderr: r.get::<_, Option<String>>(1)?.unwrap_or_default(),
                    ran_ms: r.get(2)?,
                    cpu_ms: r.get::<_, Option<i64>>(3)?.unwrap_or(0),
                    max_rss_bytes: r.get::<_, Option<i64>>(4)?.unwrap_or(0),
                })
            },
        );
        match row {
            Ok(output) => Ok(Some(output)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
    fn entry(&self, id: i64) -> StoreResult<Option<QueueEntry>> {
        let conn = self.conn.lock().unwrap();
        let row = conn.query_row(
            "SELECT id, name, state, attempts, last_error, run_after, priority, grp
               FROM jobs WHERE id = ?1",
            [id],
            |r| {
                Ok(QueueEntry {
                    id: r.get(0)?,
                    name: r.get(1)?,
                    state: r.get(2)?,
                    attempts: r.get::<_, i64>(3)? as u32,
                    last_error: r.get(4)?,
                    run_after_ms: r.get(5)?,
                    priority: priority_from_i64(r.get(6)?),
                    group: r.get(7)?,
                    after: Vec::new(),
                })
            },
        );
        match row {
            Ok(mut entry) => {
                let mut stmt =
                    conn.prepare("SELECT dep_id FROM job_deps WHERE job_id = ?1 ORDER BY dep_id")?;
                let deps = stmt.query_map([id], |r| r.get(0))?;
                entry.after = deps.collect::<Result<_, _>>()?;
                Ok(Some(entry))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
}
