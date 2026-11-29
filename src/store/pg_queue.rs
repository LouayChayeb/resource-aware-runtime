//! The durable job queue on PostgreSQL: runners on many machines can share
//! one queue.
//!
//! Two things change compared to the SQLite queue:
//!
//! - **`FOR UPDATE SKIP LOCKED`.** A claim locks the rows it picks. Another
//!   runner claiming at the same moment *skips* locked rows instead of waiting
//!   for them, so many runners can pull jobs at full speed without blocking
//!   each other and without ever getting the same job.
//!
//! - **Leases instead of process ids.** A process id means nothing on another
//!   machine, so a claim is valid until `lease_until`. A live runner keeps
//!   pushing that time forward (`heartbeat`). If it stops (crash, network
//!   cut, frozen machine), the lease expires and `recover` hands the job to
//!   someone else.
//!
//!   A runner that was only *slow* may come back after its lease expired and
//!   try to complete a job another runner now owns. `complete` only accepts
//!   the current owner (`WHERE runner = $me`), so the stale result is
//!   rejected. That check is called fencing. The job still ran twice:
//!   at-least-once, as with every queue.
//!
//! - **Concurrency groups need a lock.** SQLite runs one claim at a time, so
//!   counting a group's running jobs and claiming more is exact. Here two
//!   runners could both count "one slot left" and both take it. A claim that
//!   picked jobs of a group takes that group's advisory lock (in name order,
//!   so two claims can't wait for each other), counts again, and admits only
//!   what fits; the other runner counts after this claim commits.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use postgres::types::Type;
use postgres::{Client, NoTls};

use super::StoreResult;
use super::pg_pool::{PgPool, PooledClient};
use super::queue::{
    Backoff, CancelOutcome, Candidate, ClaimedJob, EnqueueOptions, Enqueued, Finished, GroupLimits,
    JobOutput, JobQueue, LATEST_DUE, ListFilter, ProcessSpec, QueueEntry, RETRYABLE, RetryOutcome,
    SCHEDULE_COLUMNS, Schedule, Waiting, candidate_window, dependency_failed_sql, group_deps, pick,
    priority_from_i64, room,
};
use crate::isolation::cgroup::CgroupLimits;
use crate::isolation::process::ProcessLimits;

const MIGRATION_LOCK: i64 = 0x5241_455f_5155_4555; // "RAE_QUEU"

const MIGRATIONS: &[&str] = &[
    // 1: the queue
    "CREATE TABLE queue_jobs (
        id              BIGSERIAL PRIMARY KEY,
        name            TEXT      NOT NULL,
        program         TEXT      NOT NULL,
        args            TEXT[]    NOT NULL,
        memory          BIGINT,
        cpu_seconds     BIGINT,
        wall_timeout_ms BIGINT,
        cg_memory_max   BIGINT,
        cg_cpu_percent  BIGINT,
        cg_max_pids     BIGINT,
        state           TEXT      NOT NULL DEFAULT 'queued'
                        CHECK (state IN ('queued', 'running', 'done', 'failed')),
        attempts        INT       NOT NULL DEFAULT 0,
        runner          TEXT,
        lease_until     TIMESTAMPTZ,
        last_error      TEXT
    );
    CREATE INDEX queue_jobs_by_state ON queue_jobs(state, id);",
    // 2: cancellation
    "ALTER TABLE queue_jobs
         DROP CONSTRAINT queue_jobs_state_check,
         ADD CONSTRAINT queue_jobs_state_check
             CHECK (state IN ('queued', 'running', 'done', 'failed', 'cancelled')),
         ADD COLUMN cancel_requested BOOLEAN NOT NULL DEFAULT false;",
    // 3: idempotency keys (NULLs never collide in a UNIQUE column)
    "ALTER TABLE queue_jobs ADD COLUMN idem_key TEXT UNIQUE;",
    // 4: delayed jobs
    "ALTER TABLE queue_jobs ADD COLUMN run_after TIMESTAMPTZ;",
    // 5: dependencies. One row per (job, a job it waits for).
    "CREATE TABLE job_deps (
        job_id BIGINT NOT NULL REFERENCES queue_jobs(id),
        dep_id BIGINT NOT NULL REFERENCES queue_jobs(id),
        PRIMARY KEY (job_id, dep_id)
    );
    CREATE INDEX job_deps_by_dep ON job_deps(dep_id);",
    // 6: what the last attempt printed and used
    "ALTER TABLE queue_jobs
         ADD COLUMN stdout TEXT,
         ADD COLUMN stderr TEXT,
         ADD COLUMN ran_ms BIGINT,
         ADD COLUMN cpu_ms BIGINT,
         ADD COLUMN max_rss_bytes BIGINT;",
    // 7: when a job finished, for retention, set by a trigger on every path
    // into a final state. Jobs already finished count as finished now.
    "ALTER TABLE queue_jobs ADD COLUMN finished_at TIMESTAMPTZ;
    UPDATE queue_jobs SET finished_at = now() WHERE state IN ('done', 'failed', 'cancelled');
    CREATE INDEX queue_jobs_by_finish ON queue_jobs(finished_at);
    CREATE FUNCTION queue_jobs_mark_finished() RETURNS trigger AS $$
    BEGIN
        NEW.finished_at := now();
        RETURN NEW;
    END $$ LANGUAGE plpgsql;
    CREATE TRIGGER queue_jobs_finished BEFORE UPDATE OF state ON queue_jobs
    FOR EACH ROW
    WHEN (NEW.state IN ('done', 'failed', 'cancelled') AND OLD.state IS DISTINCT FROM NEW.state)
    EXECUTE FUNCTION queue_jobs_mark_finished();",
    // 8: priorities; see PRIORITY_STEP_MS in queue.rs. The submit time is
    // kept in milliseconds so the ordering key can be indexed (PostgreSQL
    // won't index arithmetic on TIMESTAMPTZ: it depends on the time zone).
    "ALTER TABLE queue_jobs
         ADD COLUMN priority SMALLINT NOT NULL DEFAULT 1,
         ADD COLUMN queued_ms BIGINT NOT NULL
             DEFAULT (extract(epoch FROM now()) * 1000)::bigint;
    CREATE INDEX queue_jobs_by_turn
        ON queue_jobs(state, (queued_ms - priority * 30000), id);",
    // 9: concurrency groups (see `GroupLimits`).
    "ALTER TABLE queue_jobs ADD COLUMN grp TEXT;",
    // 10: schedules (see `JobQueue::add_schedule`).
    "CREATE TABLE queue_schedules (
        id          BIGSERIAL PRIMARY KEY,
        name        TEXT   NOT NULL,
        job         TEXT   NOT NULL,
        every_ms    BIGINT NOT NULL CHECK (every_ms > 0),
        anchor_ms   BIGINT NOT NULL,
        last_due_ms BIGINT
    );",
];

/// Connections per queue handle.
const POOL_SIZE: usize = 8;

/// How long the announcer lets new jobs gather before one NOTIFY.
const ANNOUNCE_AFTER: Duration = Duration::from_millis(5);

/// Announces new jobs on the schema's channel (see `PgQueue::listen`),
/// outside the jobs' own transactions and one NOTIFY for many jobs.
///
/// Why not NOTIFY inside each job's insert: PostgreSQL commits notifying
/// transactions one at a time, and each such commit then waits for its own
/// disk flush instead of sharing one with others. Measured with 8 clients:
/// 239-251 submits/s with NOTIFY in the insert, 1,135-1,165 without.
/// Here a submit only sets a flag after its job is committed; this thread
/// waits for the flag, lets 5 ms of submits gather, and sends one NOTIFY.
struct Announcer {
    shared: std::sync::Arc<(std::sync::Mutex<Announce>, std::sync::Condvar)>,
    thread: Option<std::thread::JoinHandle<()>>,
}

#[derive(Default)]
struct Announce {
    pending: bool,
    stop: bool,
}

impl Announcer {
    fn start(url: &str, schema: &str) -> StoreResult<Announcer> {
        let shared = std::sync::Arc::new((
            std::sync::Mutex::new(Announce::default()),
            std::sync::Condvar::new(),
        ));
        let (url, channel) = (url.to_string(), channel_for(schema));
        let thread = {
            let shared = std::sync::Arc::clone(&shared);
            std::thread::Builder::new()
                .name("announce".into())
                .spawn(move || {
                    // Opened at once, so no announcement waits for a
                    // connection (a loaded machine made a first connect
                    // slow enough to fail the cross-raed wake test); dropped
                    // after an error and reopened when next needed.
                    let mut client: Option<Client> = Client::connect(&url, NoTls).ok();
                    let (lock, cv) = &*shared;
                    loop {
                        {
                            let mut state = cv
                                .wait_while(lock.lock().unwrap(), |s| !s.pending && !s.stop)
                                .unwrap();
                            if state.stop {
                                return;
                            }
                            state.pending = false;
                        }
                        // Let the other submits of this moment come in too.
                        std::thread::sleep(ANNOUNCE_AFTER);
                        lock.lock().unwrap().pending = false;
                        if client.as_ref().is_none_or(Client::is_closed) {
                            client = Client::connect(&url, NoTls).ok();
                        }
                        if let Some(c) = client.as_mut()
                            && c.execute("SELECT pg_notify($1, '')", &[&channel]).is_err()
                        {
                            // Lost: listeners still look on their own
                            // within 320 ms. Reconnect next time.
                            client = None;
                        }
                    }
                })?
        };
        Ok(Announcer {
            shared,
            thread: Some(thread),
        })
    }

    /// A job was committed: announce it soon.
    fn new_job(&self) {
        let (lock, cv) = &*self.shared;
        lock.lock().unwrap().pending = true;
        cv.notify_one();
    }
}

impl Drop for Announcer {
    fn drop(&mut self) {
        let (lock, cv) = &*self.shared;
        lock.lock().unwrap().stop = true;
        cv.notify_one();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// The database's clock in Unix milliseconds: every runner, on every
/// machine, computes due times from the same clock.
const DB_NOW_MS: &str = "(extract(epoch FROM now()) * 1000)::bigint";

/// Separates group advisory locks from the migration lock and anything
/// else that uses advisory locks on the same database.
const GROUP_LOCK_SPACE: &str = "raed-group:";

pub struct PgQueue {
    /// Connections in this schema. Several, so the API's threads and the
    /// runner don't wait in one line for one connection (measured: with a
    /// single connection 8 submitting clients got ~160 submits/s). A
    /// connection the server closed (restart, network cut) is replaced:
    /// the query that finds it fails, the next one gets a new connection.
    pool: PgPool,
    announcer: Announcer,
    /// Unique per queue handle: machine, process, and time it was created.
    runner: String,
    lease: Duration,
    max_attempts: u32,
    backoff: Backoff,
    groups: GroupLimits,
}

fn opt_i64(v: Option<u64>) -> Option<i64> {
    v.map(|v| v as i64)
}

impl PgQueue {
    /// Connects and works inside `schema` (created if needed; same naming
    /// rules as `PgStore`). Claims last `lease` unless renewed.
    pub fn connect(
        url: &str,
        schema: &str,
        lease: Duration,
        max_attempts: u32,
    ) -> StoreResult<Self> {
        if !valid_schema(schema) {
            return Err(format!("invalid schema name {schema:?}").into());
        }
        let mut client = Client::connect(url, NoTls)?;
        client.batch_execute(&format!("SET search_path TO {schema}"))?;
        let mut tx = client.transaction()?;
        tx.execute("SELECT pg_advisory_xact_lock($1)", &[&MIGRATION_LOCK])?;
        tx.batch_execute(&format!(
            "CREATE SCHEMA IF NOT EXISTS {schema};
             CREATE TABLE IF NOT EXISTS queue_migrations (version INT PRIMARY KEY);"
        ))?;
        let version: i32 = tx
            .query_one(
                "SELECT COALESCE(MAX(version), 0) FROM queue_migrations",
                &[],
            )?
            .get(0);
        for (i, sql) in MIGRATIONS.iter().enumerate().skip(version as usize) {
            tx.batch_execute(sql)?;
            tx.execute(
                "INSERT INTO queue_migrations VALUES ($1)",
                &[&(i as i32 + 1)],
            )?;
        }
        tx.commit()?;
        drop(client);
        let set_path = format!("SET search_path TO {schema}");
        let pool = PgPool::new(url, POOL_SIZE, Duration::from_secs(30), move |c| {
            c.batch_execute(&set_path)
        });

        let host = std::fs::read_to_string("/etc/hostname").unwrap_or_default();
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        Ok(PgQueue {
            pool,
            announcer: Announcer::start(url, schema)?,
            runner: format!("{}:{}:{nanos}", host.trim(), std::process::id()),
            lease,
            max_attempts,
            backoff: Backoff::NONE,
            groups: GroupLimits::new(),
        })
    }

    /// Calls `on_new_job` whenever a job is queued in `schema`, by any raed
    /// (PostgreSQL LISTEN/NOTIFY), until `stop` is set. Runs on its own
    /// connection and thread; reconnects after errors. An idle runner woken
    /// this way starts a job queued elsewhere at once, instead of at its
    /// next look (up to 320 ms later).
    pub fn listen(
        url: &str,
        schema: &str,
        stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
        on_new_job: impl Fn() + Send + 'static,
    ) -> StoreResult<std::thread::JoinHandle<()>> {
        use postgres::fallible_iterator::FallibleIterator;
        use std::sync::atomic::Ordering;
        if !valid_schema(schema) {
            return Err(format!("invalid schema name {schema:?}").into());
        }
        let (url, channel) = (url.to_string(), channel_for(schema));
        Ok(std::thread::Builder::new()
            .name("listen".into())
            .spawn(move || {
                let mut wait = Duration::from_millis(100);
                while !stop.load(Ordering::SeqCst) {
                    let connected = Client::connect(&url, NoTls).and_then(|mut client| {
                        // The channel name is made of the schema name, which
                        // `connect` allows only [a-z0-9_] for.
                        client.batch_execute(&format!("LISTEN {channel}"))?;
                        Ok(client)
                    });
                    let mut client = match connected {
                        Ok(client) => client,
                        Err(_) => {
                            std::thread::sleep(wait);
                            wait = (wait * 2).min(Duration::from_secs(5));
                            continue;
                        }
                    };
                    wait = Duration::from_millis(100);
                    while !stop.load(Ordering::SeqCst) {
                        // Short timeouts, so a stop isn't held up.
                        let mut notes = client.notifications();
                        match notes.timeout_iter(Duration::from_millis(200)).next() {
                            Ok(Some(_)) => on_new_job(),
                            Ok(None) => {}
                            Err(_) => break, // connection lost: reconnect
                        }
                    }
                }
            })?)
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

    pub fn runner(&self) -> &str {
        &self.runner
    }

    /// `claim` and `claim_fitting`. Without groups and admission: one
    /// statement. Otherwise a transaction that reads candidates, locks
    /// their groups, and marks only the ones `pick` chooses.
    fn claim_inner(
        &self,
        limit: usize,
        fits: Option<&mut dyn FnMut(&Candidate) -> bool>,
    ) -> StoreResult<Vec<ClaimedJob>> {
        let mut client = self.client()?;

        // A job waiting for one that failed or was cancelled can never run:
        // it is failed during the claim (see `dependency_failed_sql`).
        //
        // No groups on this runner (the common case): one statement, so one
        // round trip, for both steps. The `WITH` part fails jobs whose
        // dependency failed; PostgreSQL always runs a data-modifying `WITH`.
        // Both parts see the same snapshot, so the claim can't pick a job the
        // `WITH` fails, but it never would: such a job waits for a job that
        // isn't `done`. Jobs of any group are left for a runner that knows
        // it.
        let rows = if self.groups.is_empty() && fits.is_none() {
            // Typed: the parameter types are sent with the statement, so
            // the client skips its separate "prepare" round trip.
            client.query_typed(
                &format!(
                    "WITH dependency_failed AS ({} RETURNING id)
                     UPDATE queue_jobs
                    SET state = 'running', attempts = attempts + 1, runner = $1,
                        lease_until = now() + make_interval(secs => $2)
                  WHERE id IN (SELECT id FROM queue_jobs
                               WHERE state = 'queued' AND (run_after IS NULL OR run_after <= now())
                                 AND grp IS NULL
                                 AND NOT EXISTS (SELECT 1 FROM job_deps d
                                                 JOIN queue_jobs p ON p.id = d.dep_id
                                                 WHERE d.job_id = queue_jobs.id
                                                   AND p.state <> 'done')
                               ORDER BY queued_ms - priority * 30000, id LIMIT $3
                               FOR UPDATE SKIP LOCKED)
                  RETURNING id, name, program, args, memory, cpu_seconds, wall_timeout_ms,
                            cg_memory_max, cg_cpu_percent, cg_max_pids, attempts",
                    dependency_failed_sql("queue_jobs")
                ),
                &[
                    (&self.runner, Type::TEXT),
                    (&self.lease.as_secs_f64(), Type::FLOAT8),
                    (&(limit as i64), Type::INT8),
                ],
            )?
        } else {
            // A job waiting for one that failed or was cancelled can never
            // run: fail it now (see `dependency_failed_sql`).
            client.batch_execute(&dependency_failed_sql("queue_jobs"))?;
            let mut tx = client.transaction()?;
            let count_running = |tx: &mut postgres::Transaction, groups: &[&String]| {
                tx.query(
                    "SELECT grp, COUNT(*) FROM queue_jobs
                  WHERE state = 'running' AND grp = ANY($1) GROUP BY grp",
                    &[&groups],
                )
                .map(|rows| {
                    rows.iter()
                        .map(|r| (r.get::<_, String>(0), r.get::<_, i64>(1)))
                        .collect::<Vec<_>>()
                })
            };
            // Groups with room, as far as this runner can tell without a lock:
            // only their jobs (and ungrouped ones) are candidates, so a full
            // group's waiting jobs can't take every candidate slot.
            let known: Vec<&String> = self.groups.keys().collect();
            let open: Vec<&String> = if known.is_empty() {
                Vec::new()
            } else {
                let running = count_running(&mut tx, &known)?;
                room(&self.groups, &running)
                    .into_iter()
                    .filter(|(_, n)| *n > 0)
                    .filter_map(|(g, _)| self.groups.get_key_value(&g).map(|(k, _)| k))
                    .collect()
            };
            let window = candidate_window(limit, fits.is_some()) as i64;
            let candidates: Vec<Waiting> = tx
                .query(
                    "SELECT id, grp, name, queued_ms FROM queue_jobs
                  WHERE state = 'queued' AND (run_after IS NULL OR run_after <= now())
                    AND NOT EXISTS (SELECT 1 FROM job_deps d
                                    JOIN queue_jobs p ON p.id = d.dep_id
                                    WHERE d.job_id = queue_jobs.id AND p.state <> 'done')
                    AND (grp IS NULL OR grp = ANY($2))
                  ORDER BY queued_ms - priority * 30000, id LIMIT $1
                  FOR UPDATE SKIP LOCKED",
                    &[&window, &open],
                )?
                .iter()
                .map(|r| Waiting {
                    id: r.get(0),
                    group: r.get(1),
                    name: r.get(2),
                    queued_ms: r.get(3),
                })
                .collect();
            // Exact count for the groups in this batch: lock them (sorted, so
            // two claims never wait for each other in a cycle), then count
            // again. A runner that claimed meanwhile has committed by now.
            let mut batch_groups: Vec<&String> =
                candidates.iter().filter_map(|c| c.group.as_ref()).collect();
            batch_groups.sort();
            batch_groups.dedup();
            for g in &batch_groups {
                tx.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                    &[&format!("{GROUP_LOCK_SPACE}{g}")],
                )?;
            }
            let room_now = if batch_groups.is_empty() {
                Default::default()
            } else {
                room(&self.groups, &count_running(&mut tx, &batch_groups)?)
            };
            let now_ms = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64;
            let admitted = pick(&candidates, room_now, fits, limit, now_ms);
            let rows = tx.query(
                "UPDATE queue_jobs
                SET state = 'running', attempts = attempts + 1, runner = $1,
                    lease_until = now() + make_interval(secs => $2)
              WHERE id = ANY($3)
              RETURNING id, name, program, args, memory, cpu_seconds, wall_timeout_ms,
                        cg_memory_max, cg_cpu_percent, cg_max_pids, attempts",
                &[&self.runner, &self.lease.as_secs_f64(), &admitted],
            )?;
            tx.commit()?;
            rows
        };
        let u = |v: Option<i64>| v.map(|v| v as u64);
        let mut jobs: Vec<ClaimedJob> = rows
            .iter()
            .map(|r| ClaimedJob {
                id: r.get(0),
                name: r.get(1),
                spec: ProcessSpec {
                    program: r.get(2),
                    args: r.get(3),
                    limits: ProcessLimits {
                        memory: u(r.get(4)),
                        cpu_seconds: u(r.get(5)),
                        wall_timeout: r
                            .get::<_, Option<i64>>(6)
                            .map(|ms| Duration::from_millis(ms as u64)),
                        cgroup: CgroupLimits {
                            memory_max: u(r.get(7)),
                            cpu_percent: r.get::<_, Option<i64>>(8).map(|v| v as u32),
                            max_pids: u(r.get(9)),
                        },
                    },
                },
                attempt: r.get::<_, i32>(10) as u32,
            })
            .collect();
        jobs.sort_by_key(|j| j.id);
        Ok(jobs)
    }

    /// The server process serving this queue's connection, for tests that
    /// cut it (`pg_terminate_backend`).
    #[doc(hidden)]
    pub fn backend_pid(&self) -> StoreResult<i32> {
        Ok(self
            .client()?
            .query_one("SELECT pg_backend_pid()", &[])?
            .get(0))
    }

    /// `complete_with` on `c`: a connection, or a transaction of many.
    fn complete_on<C: postgres::GenericClient>(
        &self,
        c: &mut C,
        id: i64,
        error: Option<&str>,
        output: Option<&JobOutput>,
    ) -> StoreResult<bool> {
        let o = output;
        // Typed, so one round trip (see the claim).
        let changed = c.execute_typed(
            "UPDATE queue_jobs
                SET stdout = CASE WHEN $7 THEN $8 ELSE stdout END,
                    stderr = CASE WHEN $7 THEN $9 ELSE stderr END,
                    ran_ms = CASE WHEN $7 THEN $10 ELSE ran_ms END,
                    cpu_ms = CASE WHEN $7 THEN $11 ELSE cpu_ms END,
                    max_rss_bytes = CASE WHEN $7 THEN $12 ELSE max_rss_bytes END,
                    runner = NULL, lease_until = NULL, last_error = $3,
                    run_after = CASE
                        WHEN $3::TEXT IS NOT NULL AND NOT cancel_requested AND attempts < $4
                        THEN now() + (
                            LEAST($5::bigint << LEAST(attempts - 1, 20), $6::bigint) / 2
                            + (id * 7919 + attempts * 104729)
                              % (LEAST($5::bigint << LEAST(attempts - 1, 20), $6::bigint) / 2 + 1)
                        )::float8 * interval '1 millisecond'
                        ELSE run_after END,
                    state = CASE WHEN $3::TEXT IS NULL THEN 'done'
                                 WHEN cancel_requested THEN 'cancelled'
                                 WHEN attempts >= $4 THEN 'failed'
                                 ELSE 'queued' END
              WHERE id = $1 AND state = 'running' AND runner = $2",
            &[
                (&id, Type::INT8),
                (&self.runner, Type::TEXT),
                (&error, Type::TEXT),
                (&(self.max_attempts as i32), Type::INT4),
                (&(self.backoff.base.as_millis() as i64), Type::INT8),
                (&(self.backoff.cap.as_millis() as i64), Type::INT8),
                (&o.is_some(), Type::BOOL),
                (&o.map(|o| o.stdout.as_str()), Type::TEXT),
                (&o.map(|o| o.stderr.as_str()), Type::TEXT),
                (&o.map(|o| o.ran_ms), Type::INT8),
                (&o.map(|o| o.cpu_ms), Type::INT8),
                (&o.map(|o| o.max_rss_bytes), Type::INT8),
            ],
        )?;
        if changed == 1 || error.is_some() {
            return Ok(changed == 1);
        }
        // A late success. This runner lost the job (its lease ran out while
        // it was slow or frozen) but the job did succeed. Fencing must stop
        // it overwriting a new owner's result, so this is accepted only if
        // nobody has claimed the job since it was taken from this runner:
        // it is still waiting (or was failed for running out of attempts)
        // and its last error names this runner. Rejecting it there would
        // throw away work that is done, run the job again, and could end a
        // job that succeeded three times as "failed" (found by chaos.rs).
        let late = c.execute(
            "UPDATE queue_jobs
                SET state = 'done', last_error = NULL, run_after = NULL
              WHERE id = $1 AND runner IS NULL AND state IN ('queued', 'failed')
                AND NOT cancel_requested
                AND last_error = 'lease of ' || $2 || ' expired'",
            &[&id, &self.runner],
        )?;
        Ok(late == 1)
    }

    /// A connection from the pool (see `pool`). The runner identity stays
    /// the same whatever connection is used, so this queue keeps its leases
    /// across reconnects.
    fn client(&self) -> StoreResult<PooledClient<'_>> {
        self.pool.get()
    }

    /// State and attempts of one job, for inspection.
    pub fn state_of(&self, id: i64) -> StoreResult<Option<(String, u32, Option<String>)>> {
        let row = self.client()?.query_opt(
            "SELECT state, attempts, last_error FROM queue_jobs WHERE id = $1",
            &[&id],
        )?;
        Ok(row.map(|r| (r.get(0), r.get::<_, i32>(1) as u32, r.get(2))))
    }
}

impl JobQueue for PgQueue {
    fn backend(&self) -> &'static str {
        "postgres"
    }

    /// If another service inserts the same key at the same moment, PostgreSQL
    /// makes this insert wait for that one to commit, then do nothing; the
    /// SELECT that follows (a new snapshot) sees the winner's row.
    ///
    /// A delay is added to the database's clock (`now()`), not this
    /// machine's: runners on several machines then all compare against the
    /// same clock, even if their own clocks disagree.
    fn enqueue_with(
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
        let delay_secs: Option<f64> = delay.map(|d| d.as_secs_f64());
        let l = &spec.limits;
        let mut client = self.client()?;
        // One statement, so one round trip (it was four: BEGIN, INSERT,
        // NOTIFY, COMMIT, at ~3 ms each here). A statement is atomic: the
        // job and its dependencies are saved together or not at all. The
        // `deps` part always runs (data-modifying WITH), and its foreign
        // keys are checked at the end of the statement, when the job row
        // exists. Listeners are told by the announcer, after the commit.
        let row = client.query_opt(
            "WITH ins AS (
                 INSERT INTO queue_jobs (name, program, args, memory, cpu_seconds,
                                         wall_timeout_ms, cg_memory_max, cg_cpu_percent,
                                         cg_max_pids, idem_key, run_after, priority, grp)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10,
                         CASE WHEN $11::float8 IS NULL THEN NULL
                              ELSE now() + $11::float8 * interval '1 second' END,
                         $12, $13)
                 ON CONFLICT (idem_key) DO NOTHING
                 RETURNING id),
             deps AS (
                 INSERT INTO job_deps (job_id, dep_id)
                 SELECT ins.id, unnest($14::bigint[]) FROM ins
                 ON CONFLICT DO NOTHING)
             SELECT id FROM ins",
            &[
                &name,
                &spec.program,
                &spec.args,
                &opt_i64(l.memory),
                &opt_i64(l.cpu_seconds),
                &l.wall_timeout.map(|d| d.as_millis() as i64),
                &opt_i64(l.cgroup.memory_max),
                &l.cgroup.cpu_percent.map(i64::from),
                &opt_i64(l.cgroup.max_pids),
                &key,
                &delay_secs,
                &(priority as i16),
                &group,
                &after,
            ],
        )?;
        Ok(match row {
            Some(r) => {
                // Only a job that can start now is worth waking runners for:
                // a woken runner claims, and for a delayed job (or one that
                // waits for others) that claim finds nothing. Those are
                // found by the runners' own looks when they come due.
                if delay.is_none() && after.is_empty() {
                    self.announcer.new_job();
                }
                Enqueued {
                    id: r.get(0),
                    created: true,
                }
            }
            // The key existed: that job. If another raed inserted the same
            // key at the same moment, PostgreSQL made this insert wait for
            // its commit, so this (new) statement sees it.
            None => Enqueued {
                id: client
                    .query_one("SELECT id FROM queue_jobs WHERE idem_key = $1", &[&key])?
                    .get(0),
                created: false,
            },
        })
    }

    fn claim(&self, limit: usize) -> StoreResult<Vec<ClaimedJob>> {
        self.claim_inner(limit, None)
    }

    fn claim_fitting(
        &self,
        limit: usize,
        fits: &mut dyn FnMut(&Candidate) -> bool,
    ) -> StoreResult<Vec<ClaimedJob>> {
        self.claim_inner(limit, Some(fits))
    }

    /// A retried job waits as described in `Backoff`, measured on the
    /// database's clock like every other time in this queue.
    fn complete(&self, id: i64, error: Option<&str>) -> StoreResult<bool> {
        self.complete_with(id, error, None)
    }

    /// The output and the end in one statement: one round trip per
    /// finished job instead of two (the runner saves jobs one after
    /// another, at ~3 ms per round trip here).
    fn complete_with(
        &self,
        id: i64,
        error: Option<&str>,
        output: Option<&JobOutput>,
    ) -> StoreResult<bool> {
        let mut client = self.client()?;
        self.complete_on(&mut *client, id, error, output)
    }

    /// All in one transaction: one commit, so one wait for the disk, for
    /// every job that ended together (each commit waits ~5 ms here; the
    /// runner used to pay that once per job).
    fn complete_many(&self, finished: &[Finished<'_>]) -> StoreResult<Vec<bool>> {
        let mut client = self.client()?;
        let mut tx = client.transaction()?;
        let accepted = finished
            .iter()
            .map(|f| self.complete_on(&mut tx, f.id, f.error, f.output))
            .collect::<StoreResult<Vec<bool>>>()?;
        tx.commit()?;
        Ok(accepted)
    }

    /// Puts back every job whose lease has run out.
    fn recover(&self) -> StoreResult<usize> {
        let changed = self.client()?.execute(
            "UPDATE queue_jobs
                SET last_error = 'lease of ' || runner || ' expired',
                    runner = NULL, lease_until = NULL,
                    state = CASE WHEN cancel_requested THEN 'cancelled'
                                 WHEN attempts >= $1 THEN 'failed'
                                 ELSE 'queued' END
              WHERE state = 'running' AND lease_until < now()",
            &[&(self.max_attempts as i32)],
        )?;
        Ok(changed as usize)
    }

    fn heartbeat(&self, ids: &[i64]) -> StoreResult<()> {
        if ids.is_empty() {
            return Ok(());
        }
        self.client()?.execute(
            "UPDATE queue_jobs SET lease_until = now() + make_interval(secs => $3)
              WHERE id = ANY($1) AND runner = $2 AND state = 'running'",
            &[&ids, &self.runner, &self.lease.as_secs_f64()],
        )?;
        Ok(())
    }

    /// Renew leases well before they run out: three times per lease.
    fn heartbeat_interval(&self) -> Option<Duration> {
        Some(self.lease / 3)
    }

    fn list(&self, f: &ListFilter) -> StoreResult<Vec<QueueEntry>> {
        let mut client = self.client()?;
        // Direction and comparison come from a fixed pair, not user text.
        let (order, cursor) = if f.newest_first {
            ("DESC", "id < $2")
        } else {
            ("ASC", "id > $2")
        };
        let limit: Option<i64> = f.limit.map(|l| l as i64); // NULL: no limit
        let rows = client.query(
            &format!(
                "SELECT id, name, state, attempts, last_error,
                        (extract(epoch FROM run_after) * 1000)::bigint, priority, grp
                   FROM queue_jobs
                  WHERE ($1::text IS NULL OR state = $1) AND ($2::bigint IS NULL OR {cursor})
                  ORDER BY id {order} LIMIT $3"
            ),
            &[&f.state, &f.after, &limit],
        )?;
        let ids: Vec<i64> = rows.iter().map(|r| r.get(0)).collect();
        // Only the dependencies of the jobs on this page.
        let pairs = client.query(
            "SELECT job_id, dep_id FROM job_deps WHERE job_id = ANY($1)",
            &[&ids],
        )?;
        let mut deps = group_deps(pairs.iter().map(|r| (r.get(0), r.get(1))));
        Ok(rows
            .iter()
            .map(|r| QueueEntry {
                after: deps.remove(&r.get::<_, i64>(0)).unwrap_or_default(),
                ..entry_from_row(r)
            })
            .collect())
    }

    fn entry(&self, id: i64) -> StoreResult<Option<QueueEntry>> {
        let mut client = self.client()?;
        let row = client.query_opt(
            "SELECT id, name, state, attempts, last_error,
                    (extract(epoch FROM run_after) * 1000)::bigint, priority, grp
               FROM queue_jobs WHERE id = $1",
            &[&id],
        )?;
        let Some(row) = row else { return Ok(None) };
        let deps = client.query(
            "SELECT dep_id FROM job_deps WHERE job_id = $1 ORDER BY dep_id",
            &[&id],
        )?;
        Ok(Some(QueueEntry {
            after: deps.iter().map(|r| r.get(0)).collect(),
            ..entry_from_row(&row)
        }))
    }

    /// One `UPDATE`: the row lock it takes means a runner claiming at the same
    /// moment sees either the queued job (and skips it once cancelled) or the
    /// running one (flagged for it).
    fn cancel(&self, id: i64) -> StoreResult<CancelOutcome> {
        let row = self.client()?.query_opt(
            // In SET, `state` is the value before this update.
            "UPDATE queue_jobs SET
                last_error = CASE WHEN state = 'queued' THEN 'cancelled before it ran'
                                  ELSE last_error END,
                state = CASE WHEN state = 'queued' THEN 'cancelled' ELSE state END,
                cancel_requested = true
              WHERE id = $1 AND state IN ('queued', 'running')
              RETURNING state",
            &[&id],
        )?;
        CancelOutcome::from_update(row.map(|r| r.get(0)), || self.entry(id))
    }

    fn cancel_requested(&self, ids: &[i64]) -> StoreResult<Vec<i64>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let rows = self.client()?.query(
            "SELECT id FROM queue_jobs
              WHERE id = ANY($1) AND runner = $2 AND state = 'running' AND cancel_requested",
            &[&ids, &self.runner],
        )?;
        Ok(rows.iter().map(|r| r.get(0)).collect())
    }

    /// `queued_ms` takes its default: the database's clock, like `run_after`.
    /// Same-key retries arriving together: PostgreSQL makes the second
    /// insert wait for the first to commit, then do nothing; the SELECT
    /// after it sees the winner (as in `enqueue_with`).
    fn retry_keyed(&self, id: i64, key: Option<&str>) -> StoreResult<RetryOutcome> {
        let mut client = self.client()?;
        let new_id: Option<i64> = client
            .query_opt(
                &format!(
                    "INSERT INTO queue_jobs (name, program, args, memory, cpu_seconds,
                                             wall_timeout_ms, cg_memory_max, cg_cpu_percent,
                                             cg_max_pids, priority, grp, idem_key)
                     SELECT name, program, args, memory, cpu_seconds, wall_timeout_ms,
                            cg_memory_max, cg_cpu_percent, cg_max_pids, priority, grp, $2
                       FROM queue_jobs WHERE id = $1 AND {RETRYABLE}
                     ON CONFLICT (idem_key) DO NOTHING
                     RETURNING id"
                ),
                &[&id, &key],
            )?
            .map(|r| r.get(0));
        if new_id.is_some() {
            self.announcer.new_job();
        }
        if new_id.is_none()
            && let Some(key) = key
            && let Some(row) =
                client.query_opt("SELECT id FROM queue_jobs WHERE idem_key = $1", &[&key])?
        {
            return Ok(RetryOutcome::Existing(row.get(0)));
        }
        drop(client);
        RetryOutcome::from_insert(new_id, || self.entry(id))
    }

    fn record_output(&self, id: i64, o: &JobOutput) -> StoreResult<bool> {
        let changed = self.client()?.execute(
            "UPDATE queue_jobs
                SET stdout = $2, stderr = $3, ran_ms = $4, cpu_ms = $5, max_rss_bytes = $6
              WHERE id = $1 AND runner = $7 AND state = 'running'",
            &[
                &id,
                &o.stdout,
                &o.stderr,
                &o.ran_ms,
                &o.cpu_ms,
                &o.max_rss_bytes,
                &self.runner,
            ],
        )?;
        Ok(changed == 1)
    }

    fn output(&self, id: i64) -> StoreResult<Option<JobOutput>> {
        let row = self.client()?.query_opt(
            "SELECT stdout, stderr, ran_ms, cpu_ms, max_rss_bytes FROM queue_jobs
              WHERE id = $1 AND ran_ms IS NOT NULL",
            &[&id],
        )?;
        Ok(row.map(|r| JobOutput {
            stdout: r.get::<_, Option<String>>(0).unwrap_or_default(),
            stderr: r.get::<_, Option<String>>(1).unwrap_or_default(),
            ran_ms: r.get(2),
            cpu_ms: r.get::<_, Option<i64>>(3).unwrap_or(0),
            max_rss_bytes: r.get::<_, Option<i64>>(4).unwrap_or(0),
        }))
    }

    /// One statement: the jobs to delete, their dependency rows, then the
    /// jobs. Foreign keys are checked at the end of the statement, after
    /// both deletes.
    fn purge_finished(&self, older_than: Duration) -> StoreResult<usize> {
        let deleted = self.client()?.execute(
            "WITH old AS (
                 SELECT id FROM queue_jobs j
                  WHERE j.state IN ('done', 'failed', 'cancelled')
                    AND j.finished_at < now() - make_interval(secs => $1)
                    AND NOT EXISTS (SELECT 1 FROM job_deps d JOIN queue_jobs w ON w.id = d.job_id
                                     WHERE d.dep_id = j.id AND w.state IN ('queued', 'running'))
             ), deps AS (
                 DELETE FROM job_deps
                  WHERE job_id IN (SELECT id FROM old) OR dep_id IN (SELECT id FROM old)
             )
             DELETE FROM queue_jobs WHERE id IN (SELECT id FROM old)",
            &[&older_than.as_secs_f64()],
        )?;
        Ok(deleted as usize)
    }

    fn add_schedule(
        &self,
        name: &str,
        job: &str,
        every: Duration,
        anchor_ms: Option<i64>,
    ) -> StoreResult<Schedule> {
        let row = self.client()?.query_one(
            &format!(
                "INSERT INTO queue_schedules (name, job, every_ms, anchor_ms)
                 VALUES ($1, $2, $3, COALESCE($4, {DB_NOW_MS}))
                 RETURNING {SCHEDULE_COLUMNS}"
            ),
            &[&name, &job, &(every.as_millis() as i64), &anchor_ms],
        )?;
        Ok(schedule_from_row(&row))
    }

    fn schedules(&self) -> StoreResult<Vec<Schedule>> {
        let rows = self.client()?.query(
            &format!("SELECT {SCHEDULE_COLUMNS} FROM queue_schedules ORDER BY id"),
            &[],
        )?;
        Ok(rows.iter().map(schedule_from_row).collect())
    }

    fn delete_schedule(&self, id: i64) -> StoreResult<bool> {
        Ok(self
            .client()?
            .execute("DELETE FROM queue_schedules WHERE id = $1", &[&id])?
            == 1)
    }

    fn due_schedules(&self) -> StoreResult<Vec<(Schedule, i64)>> {
        let due = LATEST_DUE.replace("NOW", DB_NOW_MS);
        let rows = self.client()?.query(
            &format!(
                "SELECT {SCHEDULE_COLUMNS}, {due} FROM queue_schedules
                  WHERE {DB_NOW_MS} >= anchor_ms AND (last_due_ms IS NULL OR {due} > last_due_ms)
                  ORDER BY id"
            ),
            &[],
        )?;
        Ok(rows
            .iter()
            .map(|r| (schedule_from_row(r), r.get(6)))
            .collect())
    }

    fn advance_schedule(&self, id: i64, due_ms: i64) -> StoreResult<bool> {
        let changed = self.client()?.execute(
            "UPDATE queue_schedules SET last_due_ms = $2
              WHERE id = $1 AND (last_due_ms IS NULL OR last_due_ms < $2)",
            &[&id, &due_ms],
        )?;
        Ok(changed == 1)
    }

    fn counts(&self) -> StoreResult<Vec<(String, u64)>> {
        let rows = self.client()?.query(
            "SELECT state, COUNT(*) FROM queue_jobs GROUP BY state ORDER BY state",
            &[],
        )?;
        Ok(rows
            .iter()
            .map(|r| (r.get(0), r.get::<_, i64>(1) as u64))
            .collect())
    }

    fn queued(&self) -> StoreResult<u64> {
        let row = self.client()?.query_one(
            "SELECT COUNT(*) FROM queue_jobs WHERE state = 'queued'",
            &[],
        )?;
        Ok(row.get::<_, i64>(0) as u64)
    }
}

/// Schema names become SQL identifiers (search_path, LISTEN), so only
/// [a-z0-9_] are allowed.
fn valid_schema(schema: &str) -> bool {
    !schema.is_empty()
        && schema
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// The channel new jobs of `schema` are announced on.
fn channel_for(schema: &str) -> String {
    format!("raed_jobs_{schema}")
}

fn schedule_from_row(r: &postgres::Row) -> Schedule {
    Schedule {
        id: r.get(0),
        name: r.get(1),
        job: r.get(2),
        every_ms: r.get(3),
        anchor_ms: r.get(4),
        last_due_ms: r.get(5),
    }
}

fn entry_from_row(r: &postgres::Row) -> QueueEntry {
    QueueEntry {
        id: r.get(0),
        name: r.get(1),
        state: r.get(2),
        attempts: r.get::<_, i32>(3) as u32,
        last_error: r.get(4),
        run_after_ms: r.get(5),
        priority: priority_from_i64(r.get::<_, i16>(6) as i64),
        group: r.get(7),
        after: Vec::new(),
    }
}
