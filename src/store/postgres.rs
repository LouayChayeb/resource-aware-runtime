//! Job history in PostgreSQL: a database server the runtime talks to over a
//! network connection.
//!
//! What changes compared to SQLite:
//! - Every statement is a network round trip. Saving a batch row by row costs
//!   one round trip per row, so `record` sends the whole batch as arrays in a
//!   single `INSERT ... SELECT FROM UNNEST(...)` statement instead.
//! - Many connections can write at once. Each `PgStore` keeps a pool of them;
//!   several of them (threads, processes, machines) can share one database.
//! - Several programs may start at the same moment and all try to create the
//!   schema. A transaction-level advisory lock makes them take turns.
//! - Each store works inside its own PostgreSQL *schema* (a namespace of
//!   tables), so tests can use a fresh, empty one each and drop it after.

use std::time::Duration;

use super::pg_pool::PgPool;

use super::{HistoryStore, JobRecord, JobRow, NameStats, RunId, StoreResult, from_micros};
use crate::exec::job::JobReport;

/// Where the local development server from `scripts/postgres.sh` listens.
/// Override with the `RAE_DATABASE_URL` environment variable.
pub const DEFAULT_URL: &str = "host=127.0.0.1 port=55432 user=postgres dbname=postgres";

/// Any number; every runtime that migrates the schema uses the same one.
const MIGRATION_LOCK: i64 = 0x5241_455f_4d49_4752; // "RAE_MIGR"

/// Schema, one entry per version, like the SQLite store.
const MIGRATIONS: &[&str] = &[
    // 1: runs and jobs
    "CREATE TABLE runs (
        id         BIGSERIAL   PRIMARY KEY,
        started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        workers    BIGINT      NOT NULL,
        scheduler  TEXT        NOT NULL,
        label      TEXT        NOT NULL
    );
    CREATE TABLE jobs (
        run_id          BIGINT NOT NULL REFERENCES runs(id),
        job_id          BIGINT NOT NULL,
        name            TEXT   NOT NULL,
        priority        TEXT   NOT NULL,
        reserved_bytes  BIGINT NOT NULL,
        waited_us       BIGINT NOT NULL,
        ran_us          BIGINT NOT NULL,
        cpu_us          BIGINT NOT NULL,
        allocated_bytes BIGINT NOT NULL,
        peak_bytes      BIGINT NOT NULL,
        outcome         TEXT   NOT NULL,
        error           TEXT,
        exit            TEXT,
        max_rss_bytes   BIGINT,
        PRIMARY KEY (run_id, job_id)
    );
    CREATE INDEX jobs_by_name ON jobs(name);",
];

pub struct PgStore {
    // Each method borrows a connection, so threads sharing one store run
    // their queries in parallel, up to the pool's size.
    pool: PgPool,
    schema: String,
}

/// Connections a `PgStore` keeps open at most, unless set otherwise.
pub const DEFAULT_POOL_SIZE: usize = 4;

/// The database URL from `RAE_DATABASE_URL`, or the local default.
pub fn database_url() -> String {
    std::env::var("RAE_DATABASE_URL").unwrap_or_else(|_| DEFAULT_URL.to_string())
}

impl PgStore {
    /// Connects and works inside `schema`, creating it and its tables if
    /// needed. Schema names can't be passed as query parameters, so only
    /// lowercase letters, digits and `_` are accepted.
    pub fn connect(url: &str, schema: &str) -> StoreResult<Self> {
        Self::connect_with_pool_size(url, schema, DEFAULT_POOL_SIZE)
    }

    pub fn connect_with_pool_size(
        url: &str,
        schema: &str,
        connections: usize,
    ) -> StoreResult<Self> {
        let valid = !schema.is_empty()
            && schema
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
        if !valid {
            return Err(format!("invalid schema name {schema:?}").into());
        }

        // Every connection the pool opens starts in this store's schema:
        // unqualified table names then mean `schema.table`.
        let set_path = format!("SET search_path TO {schema}");
        let pool = PgPool::new(url, connections, Duration::from_secs(30), move |c| {
            c.batch_execute(&set_path)
        });

        let mut client = pool.get()?;
        let mut tx = client.transaction()?;
        // Held until commit: concurrent starters migrate one after another.
        tx.execute("SELECT pg_advisory_xact_lock($1)", &[&MIGRATION_LOCK])?;
        tx.batch_execute(&format!(
            "CREATE SCHEMA IF NOT EXISTS {schema};
             CREATE TABLE IF NOT EXISTS schema_migrations (version INT PRIMARY KEY);"
        ))?;
        let version: i32 = tx
            .query_one(
                "SELECT COALESCE(MAX(version), 0) FROM schema_migrations",
                &[],
            )?
            .get(0);
        for (i, sql) in MIGRATIONS.iter().enumerate().skip(version as usize) {
            tx.batch_execute(sql)?;
            tx.execute(
                "INSERT INTO schema_migrations (version) VALUES ($1)",
                &[&(i as i32 + 1)],
            )?;
        }
        tx.commit()?;
        drop(client);

        Ok(PgStore {
            pool,
            schema: schema.to_string(),
        })
    }

    pub fn schema(&self) -> &str {
        &self.schema
    }

    /// The connection pool behind this store.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub fn schema_version(&self) -> StoreResult<i32> {
        let row = self.pool.get()?.query_one(
            "SELECT COALESCE(MAX(version), 0) FROM schema_migrations",
            &[],
        )?;
        Ok(row.get(0))
    }

    /// Deletes this store's schema and every table in it.
    pub fn drop_schema(self) -> StoreResult<()> {
        self.pool
            .get()?
            .batch_execute(&format!("DROP SCHEMA {} CASCADE", self.schema))?;
        Ok(())
    }

    /// Saves reports with one INSERT per row (one network round trip each),
    /// inside a transaction. Only here to measure the difference; use `record`.
    pub fn record_row_by_row(&self, run: RunId, reports: &[JobReport]) -> StoreResult<()> {
        let mut client = self.pool.get()?;
        let mut tx = client.transaction()?;
        let stmt = tx.prepare(
            "INSERT INTO jobs (run_id, job_id, name, priority, reserved_bytes, waited_us,
                               ran_us, cpu_us, allocated_bytes, peak_bytes, outcome, error,
                               exit, max_rss_bytes)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)",
        )?;
        for report in reports {
            let r = JobRecord::from_report(report);
            tx.execute(
                &stmt,
                &[
                    &run,
                    &r.job_id,
                    &r.name,
                    &r.priority,
                    &r.reserved_bytes,
                    &r.waited_us,
                    &r.ran_us,
                    &r.cpu_us,
                    &r.allocated_bytes,
                    &r.peak_bytes,
                    &r.outcome,
                    &r.error,
                    &r.exit,
                    &r.max_rss_bytes,
                ],
            )?;
        }
        tx.commit()?;
        Ok(())
    }
}

impl HistoryStore for PgStore {
    fn backend(&self) -> &'static str {
        "postgres"
    }

    fn start_run(&self, workers: usize, scheduler: &str, label: &str) -> StoreResult<RunId> {
        let row = self.pool.get()?.query_one(
            "INSERT INTO runs (workers, scheduler, label) VALUES ($1, $2, $3) RETURNING id",
            &[&(workers as i64), &scheduler, &label],
        )?;
        Ok(row.get(0))
    }

    /// One statement for the whole batch: each column travels as an array and
    /// `UNNEST` turns the arrays back into rows on the server. A single
    /// statement is also atomic on its own.
    fn record(&self, run: RunId, reports: &[JobReport]) -> StoreResult<()> {
        if reports.is_empty() {
            return Ok(());
        }
        let records: Vec<JobRecord> = reports.iter().map(JobRecord::from_report).collect();
        let col = |f: fn(&JobRecord) -> i64| records.iter().map(f).collect::<Vec<i64>>();
        let job_id = col(|r| r.job_id);
        let reserved = col(|r| r.reserved_bytes);
        let waited = col(|r| r.waited_us);
        let ran = col(|r| r.ran_us);
        let cpu = col(|r| r.cpu_us);
        let allocated = col(|r| r.allocated_bytes);
        let peak = col(|r| r.peak_bytes);
        let name: Vec<&str> = records.iter().map(|r| r.name).collect();
        let priority: Vec<&str> = records.iter().map(|r| r.priority.as_str()).collect();
        let outcome: Vec<&str> = records.iter().map(|r| r.outcome).collect();
        let error: Vec<Option<&str>> = records.iter().map(|r| r.error).collect();
        let exit: Vec<Option<&str>> = records.iter().map(|r| r.exit.as_deref()).collect();
        let max_rss: Vec<Option<i64>> = records.iter().map(|r| r.max_rss_bytes).collect();

        self.pool.get()?.execute(
            "INSERT INTO jobs (run_id, job_id, name, priority, reserved_bytes, waited_us,
                               ran_us, cpu_us, allocated_bytes, peak_bytes, outcome, error,
                               exit, max_rss_bytes)
             SELECT $1, * FROM UNNEST(
                 $2::BIGINT[], $3::TEXT[], $4::TEXT[], $5::BIGINT[], $6::BIGINT[],
                 $7::BIGINT[], $8::BIGINT[], $9::BIGINT[], $10::BIGINT[], $11::TEXT[],
                 $12::TEXT[], $13::TEXT[], $14::BIGINT[])",
            &[
                &run, &job_id, &name, &priority, &reserved, &waited, &ran, &cpu, &allocated, &peak,
                &outcome, &error, &exit, &max_rss,
            ],
        )?;
        Ok(())
    }

    fn runs(&self) -> StoreResult<Vec<(RunId, String, u64)>> {
        let rows = self.pool.get()?.query(
            "SELECT r.id, r.label, COUNT(j.job_id)
             FROM runs r LEFT JOIN jobs j ON j.run_id = r.id
             GROUP BY r.id ORDER BY r.id",
            &[],
        )?;
        Ok(rows
            .iter()
            .map(|r| (r.get(0), r.get(1), r.get::<_, i64>(2) as u64))
            .collect())
    }

    fn outcome_counts(&self, run: RunId) -> StoreResult<Vec<(String, u64)>> {
        let rows = self.pool.get()?.query(
            "SELECT outcome, COUNT(*) FROM jobs WHERE run_id = $1
             GROUP BY outcome ORDER BY outcome",
            &[&run],
        )?;
        Ok(rows
            .iter()
            .map(|r| (r.get(0), r.get::<_, i64>(1) as u64))
            .collect())
    }

    fn slowest(&self, n: usize) -> StoreResult<Vec<JobRow>> {
        let rows = self.pool.get()?.query(
            "SELECT run_id, job_id, name, waited_us, ran_us, outcome, error
             FROM jobs ORDER BY ran_us DESC, run_id, job_id LIMIT $1",
            &[&(n as i64)],
        )?;
        Ok(rows
            .iter()
            .map(|r| JobRow {
                run_id: r.get(0),
                job_id: r.get::<_, i64>(1) as u64,
                name: r.get(2),
                waited: from_micros(r.get(3)),
                ran: from_micros(r.get(4)),
                outcome: r.get(5),
                error: r.get(6),
            })
            .collect())
    }

    fn stats_by_name(&self) -> StoreResult<Vec<NameStats>> {
        // COUNT(*) FILTER (WHERE ...) is PostgreSQL's way of counting only
        // the rows that match; AVG returns NUMERIC, so cast to a float.
        let rows = self.pool.get()?.query(
            "SELECT name, COUNT(*), COUNT(*) FILTER (WHERE outcome <> 'completed'),
                    AVG(waited_us)::FLOAT8, AVG(ran_us)::FLOAT8, MAX(ran_us)
             FROM jobs GROUP BY name
             ORDER BY COUNT(*) FILTER (WHERE outcome <> 'completed')::FLOAT8 / COUNT(*) DESC, name",
            &[],
        )?;
        Ok(rows
            .iter()
            .map(|r| NameStats {
                name: r.get(0),
                runs: r.get::<_, i64>(1) as u64,
                failures: r.get::<_, i64>(2) as u64,
                avg_wait: from_micros(r.get::<_, f64>(3) as i64),
                avg_run: from_micros(r.get::<_, f64>(4) as i64),
                max_run: from_micros(r.get(5)),
            })
            .collect())
    }

    fn error_of(&self, run: RunId, job: u64) -> StoreResult<Option<Option<String>>> {
        let row = self.pool.get()?.query_opt(
            "SELECT error FROM jobs WHERE run_id = $1 AND job_id = $2",
            &[&run, &(job as i64)],
        )?;
        Ok(row.map(|r| r.get(0)))
    }
}
