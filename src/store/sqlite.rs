//! Job history in SQLite: a whole SQL database in a single file, linked into
//! the program (no server).
//!
//! Points worth knowing, all used below:
//! - schema versions with `PRAGMA user_version`, so old files are upgraded
//! - WAL journal mode: readers don't block the writer
//! - parameters (`?1`) instead of formatting values into SQL text, which
//!   prevents SQL injection and lets SQLite reuse the compiled statement
//! - one transaction per batch: without it, every insert is its own
//!   transaction and waits for the disk

use std::path::Path;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OptionalExtension, params};

use super::{HistoryStore, JobRecord, JobRow, NameStats, RunId, StoreResult, from_micros};
use crate::exec::job::JobReport;

/// Schema, one entry per version. Version N is reached by running entry N-1.
/// Never edit an entry once released; add a new one instead.
const MIGRATIONS: &[&str] = &[
    // 1: runs and jobs
    "CREATE TABLE runs (
        id         INTEGER PRIMARY KEY,
        started_ms INTEGER NOT NULL,
        workers    INTEGER NOT NULL,
        scheduler  TEXT    NOT NULL,
        label      TEXT    NOT NULL
    );
    CREATE TABLE jobs (
        run_id          INTEGER NOT NULL REFERENCES runs(id),
        job_id          INTEGER NOT NULL,
        name            TEXT    NOT NULL,
        priority        TEXT    NOT NULL,
        reserved_bytes  INTEGER NOT NULL,
        waited_us       INTEGER NOT NULL,
        ran_us          INTEGER NOT NULL,
        cpu_us          INTEGER NOT NULL,
        allocated_bytes INTEGER NOT NULL,
        peak_bytes      INTEGER NOT NULL,
        outcome         TEXT    NOT NULL,
        error           TEXT,
        exit            TEXT,
        max_rss_bytes   INTEGER,
        PRIMARY KEY (run_id, job_id)
    );
    CREATE INDEX jobs_by_name ON jobs(name);",
];

pub struct SqliteStore {
    // `Connection` can move between threads but not be shared, so a Mutex
    // makes the store usable from any thread.
    conn: Mutex<Connection>,
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

impl SqliteStore {
    /// Opens (or creates) the database file and brings its schema up to date.
    pub fn open(path: impl AsRef<Path>) -> rusqlite::Result<Self> {
        let conn = Connection::open(path)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        // NORMAL is safe with WAL: a power cut can lose the last commits,
        // never corrupt the file.
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        Self::setup(conn)
    }

    /// A database that lives only in memory, for tests.
    pub fn open_in_memory() -> rusqlite::Result<Self> {
        Self::setup(Connection::open_in_memory()?)
    }

    fn setup(mut conn: Connection) -> rusqlite::Result<Self> {
        conn.pragma_update(None, "foreign_keys", true)?;
        let version: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
        let tx = conn.transaction()?;
        for (i, sql) in MIGRATIONS.iter().enumerate().skip(version as usize) {
            tx.execute_batch(sql)?;
            tx.pragma_update(None, "user_version", i as i64 + 1)?;
        }
        tx.commit()?;
        Ok(SqliteStore {
            conn: Mutex::new(conn),
        })
    }

    pub fn schema_version(&self) -> usize {
        self.conn
            .lock()
            .unwrap()
            .pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))
            .map_or(0, |v| v as usize)
    }

    /// Saves reports one statement at a time with no surrounding transaction,
    /// so each insert commits (and syncs) separately. Only here to measure
    /// the difference; use `record`.
    pub fn record_without_transaction(&self, run: RunId, reports: &[JobReport]) -> StoreResult<()> {
        let conn = self.conn.lock().unwrap();
        Ok(insert_reports(&conn, run, reports)?)
    }
}

impl HistoryStore for SqliteStore {
    fn backend(&self) -> &'static str {
        "sqlite"
    }

    fn start_run(&self, workers: usize, scheduler: &str, label: &str) -> StoreResult<RunId> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO runs (started_ms, workers, scheduler, label) VALUES (?1, ?2, ?3, ?4)",
            params![now_ms(), workers as i64, scheduler, label],
        )?;
        Ok(conn.last_insert_rowid())
    }

    fn record(&self, run: RunId, reports: &[JobReport]) -> StoreResult<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        insert_reports(&tx, run, reports)?;
        Ok(tx.commit()?)
    }

    fn runs(&self) -> StoreResult<Vec<(RunId, String, u64)>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT r.id, r.label, COUNT(j.job_id)
             FROM runs r LEFT JOIN jobs j ON j.run_id = r.id
             GROUP BY r.id ORDER BY r.id",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get::<_, i64>(2)? as u64))
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    fn outcome_counts(&self, run: RunId) -> StoreResult<Vec<(String, u64)>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT outcome, COUNT(*) FROM jobs WHERE run_id = ?1
             GROUP BY outcome ORDER BY outcome",
        )?;
        let rows = stmt.query_map([run], |r| Ok((r.get(0)?, r.get::<_, i64>(1)? as u64)))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    fn slowest(&self, n: usize) -> StoreResult<Vec<JobRow>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT run_id, job_id, name, waited_us, ran_us, outcome, error
             FROM jobs ORDER BY ran_us DESC, run_id, job_id LIMIT ?1",
        )?;
        let rows = stmt.query_map([n as i64], |r| {
            Ok(JobRow {
                run_id: r.get(0)?,
                job_id: r.get::<_, i64>(1)? as u64,
                name: r.get(2)?,
                waited: from_micros(r.get(3)?),
                ran: from_micros(r.get(4)?),
                outcome: r.get(5)?,
                error: r.get(6)?,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    fn stats_by_name(&self) -> StoreResult<Vec<NameStats>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT name, COUNT(*), SUM(outcome != 'completed'),
                    AVG(waited_us), AVG(ran_us), MAX(ran_us)
             FROM jobs GROUP BY name
             ORDER BY 1.0 * SUM(outcome != 'completed') / COUNT(*) DESC, name",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(NameStats {
                name: r.get(0)?,
                runs: r.get::<_, i64>(1)? as u64,
                failures: r.get::<_, i64>(2)? as u64,
                avg_wait: from_micros(r.get::<_, f64>(3)? as i64),
                avg_run: from_micros(r.get::<_, f64>(4)? as i64),
                max_run: from_micros(r.get(5)?),
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    fn error_of(&self, run: RunId, job: u64) -> StoreResult<Option<Option<String>>> {
        let conn = self.conn.lock().unwrap();
        Ok(conn
            .query_row(
                "SELECT error FROM jobs WHERE run_id = ?1 AND job_id = ?2",
                params![run, job as i64],
                |r| r.get(0),
            )
            .optional()?)
    }
}

fn insert_reports(conn: &Connection, run: RunId, reports: &[JobReport]) -> rusqlite::Result<()> {
    // Prepared once, executed per row: SQLite parses the SQL a single time.
    let mut stmt = conn.prepare_cached(
        "INSERT INTO jobs (run_id, job_id, name, priority, reserved_bytes, waited_us,
                           ran_us, cpu_us, allocated_bytes, peak_bytes, outcome, error,
                           exit, max_rss_bytes)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
    )?;
    for report in reports {
        let r = JobRecord::from_report(report);
        stmt.execute(params![
            run,
            r.job_id,
            r.name,
            r.priority,
            r.reserved_bytes,
            r.waited_us,
            r.ran_us,
            r.cpu_us,
            r.allocated_bytes,
            r.peak_bytes,
            r.outcome,
            r.error,
            r.exit,
            r.max_rss_bytes,
        ])?;
    }
    Ok(())
}
