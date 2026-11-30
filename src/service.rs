//! `raed`: the runtime as a long-running service.
//!
//! ```text
//!   HTTP client ──POST /jobs──> durable queue (SQLite) ──claim──> worker pool
//!                                     ^                               │
//!                    GET /jobs ───────┘          history (SQLite) <───┘ every report
//!                    GET /metrics ──────────────> pool metrics
//!                    DELETE /jobs/{id} ─> cancel (queued: at once; running:
//!                                         the runner kills it)
//! ```
//!
//! Jobs are process jobs. They are stored before `POST /jobs` answers, so a
//! job accepted by the API survives a crash or restart of the service.
//!
//! Shutdown is graceful: `stop` (or SIGINT / SIGTERM in the `raed` binary)
//! makes the API refuse new jobs (503), the runner stops claiming, jobs
//! already running finish and are recorded, then everything exits. Jobs still
//! queued stay in the queue for the next start.

use std::collections::BTreeMap;
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::exec::admission::{Admission as ResourceAdmission, Budget, CgroupGauge};
use crate::exec::job::JobReport;
use crate::exec::job::Priority;
use crate::exec::pool::{MetricsHandle, WorkerPool};
use crate::isolation::cgroup::CgroupLimits;
use crate::isolation::process::ProcessLimits;
use crate::measure::http::{HttpServer, Request, Response, metrics_route};
use crate::measure::metrics::HttpMetrics;
use crate::store::pg_queue::PgQueue;
use crate::store::postgres::PgStore;
pub use crate::store::queue::GroupLimits;
use crate::store::queue::{
    Backoff, CancelOutcome, DurableQueue, EnqueueOptions, JobQueue, ListFilter, ProcessSpec,
    QueueEntry, RetryOutcome, Schedule,
};
use crate::store::runner::{RunnerStats, ServeOptions, Wake, serve_queue_with};
use crate::store::sqlite::SqliteStore;
use crate::store::{HistoryStore, RunId, StoreResult};

/// Where the queue and the history live.
#[derive(Debug, Clone)]
pub enum Backend {
    /// Two SQLite files: one service on one machine.
    Sqlite {
        queue_path: PathBuf,
        history_path: PathBuf,
    },
    /// A PostgreSQL schema: any number of services, on any machines, share
    /// one queue. A service that stops renewing its leases (crash, network
    /// cut) loses its jobs to the others after `lease`.
    Postgres {
        url: String,
        schema: String,
        lease: Duration,
    },
}

#[derive(Debug, Clone)]
pub struct ServiceConfig {
    /// Where the API listens, e.g. "127.0.0.1:7878" (port 0: any free port).
    pub listen: String,
    pub backend: Backend,
    pub workers: usize,
    /// Tries per job before it is marked failed.
    pub max_attempts: u32,
    /// Wait before the first retry; it doubles with each failure (with
    /// jitter, at most 5 minutes). Zero: retry at once.
    pub retry_backoff: Duration,
    /// Delete finished jobs this long after they finished (except ones a
    /// waiting job still depends on). `None`: keep them forever.
    pub retention: Option<Duration>,
    /// Refuse new jobs (503 with `Retry-After`) while this many are already
    /// waiting. `None`: no limit. A soft limit: each submit counts, then
    /// inserts, so submits arriving at the same moment can each see room and
    /// all get in. Bounded by who can be between the count and the insert at
    /// once: per raed its HTTP threads (8) and its scheduler, so at most
    /// 9 x the number of raeds sharing the queue over the limit.
    pub max_queued: Option<u64>,
    /// Limits every job gets, whatever it asks for.
    pub job_limits: JobLimits,
    /// Concurrency groups a job may name, and how many of each may run at
    /// once (`gpu` → 1). Every `raed` sharing a queue should use the same.
    pub groups: GroupLimits,
    /// Resource-aware admission: start a job only if its expected CPU and
    /// memory (learned from earlier runs of the same name) fit in this
    /// budget. `workers` is then only a ceiling. `None`: `workers` jobs at
    /// a time, whatever they need.
    pub admission: Option<Budget>,
    /// With admission: also watch the cgroup's real memory use and memory
    /// pressure (PSI), and start nothing while memory stalls.
    pub admission_brake: bool,
    /// With a token, every `/jobs` request must send `Authorization: Bearer
    /// <token>`. Without one, raed only answers requests addressed to this
    /// machine (`Host: localhost`, `127.0.0.1` or `[::1]`) and refuses to
    /// listen on any other address.
    pub token: Option<String>,
}

/// Service-wide limits on submitted jobs. Without them, one job that sets no
/// timeout can hold a worker forever, and a job may ask for any amount of
/// memory.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JobLimits {
    /// Timeout for jobs that set none.
    pub default_timeout: Option<Duration>,
    /// Longest `timeout_ms` a job may ask for (400 beyond it).
    pub max_timeout: Option<Duration>,
    /// Largest `memory_bytes` a job may ask for (400 beyond it); a job that
    /// sets none gets this, or the limit would only bind jobs that
    /// volunteer one.
    pub max_memory: Option<u64>,
}

impl JobLimits {
    /// Fills in defaults, or says which limit the job asks too much of.
    fn apply(&self, limits: &mut ProcessLimits) -> Result<(), String> {
        if let (Some(asked), Some(max)) = (limits.wall_timeout, self.max_timeout)
            && asked > max
        {
            return Err(format!(
                "timeout_ms must be at most {} on this raed\n",
                max.as_millis()
            ));
        }
        if let (Some(asked), Some(max)) = (limits.memory, self.max_memory)
            && asked > max
        {
            return Err(format!("memory_bytes must be at most {max} on this raed\n"));
        }
        limits.wall_timeout = limits.wall_timeout.or(self.default_timeout);
        limits.memory = limits.memory.or(self.max_memory);
        Ok(())
    }

    fn check(&self) -> StoreResult<()> {
        if let (Some(default), Some(max)) = (self.default_timeout, self.max_timeout)
            && default > max
        {
            return Err(format!(
                "the default timeout ({default:?}) is longer than the maximum ({max:?})"
            )
            .into());
        }
        Ok(())
    }
}

/// What `POST /jobs` admits.
#[derive(Debug, Clone)]
struct Admission {
    max_queued: Option<u64>,
    job_limits: JobLimits,
    groups: GroupLimits,
}

/// The web page served at `GET /`: one file, no build step, compiled into
/// the binary. It only uses the JSON API below.
const UI: &str = include_str!("ui.html");

/// Body of `POST /jobs`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmitJob {
    pub name: String,
    pub program: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub limits: LimitsJson,
    /// Don't start before this many milliseconds have passed.
    #[serde(default)]
    pub delay_ms: Option<u64>,
    /// Ids of jobs that must end `done` first.
    #[serde(default)]
    pub after: Vec<i64>,
    /// "low", "normal" (the default) or "high": higher priorities get an
    /// earlier turn (see `PRIORITY_STEP_MS`).
    #[serde(default)]
    pub priority: Option<String>,
    /// A concurrency group this `raed` was started with (`--group`).
    #[serde(default)]
    pub group: Option<String>,
}

/// Longest delay accepted: 30 days.
const MAX_DELAY_MS: u64 = 30 * 24 * 3600 * 1000;
/// Most jobs one job may wait for.
const MAX_DEPENDENCIES: usize = 50;

/// Optional limits in `POST /jobs`; all absent means none.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LimitsJson {
    pub memory_bytes: Option<u64>,
    pub cpu_seconds: Option<u64>,
    pub timeout_ms: Option<u64>,
    pub cgroup_memory_bytes: Option<u64>,
    pub cgroup_cpu_percent: Option<u32>,
    pub cgroup_max_pids: Option<u64>,
}

impl From<LimitsJson> for ProcessLimits {
    fn from(l: LimitsJson) -> Self {
        ProcessLimits {
            memory: l.memory_bytes,
            cpu_seconds: l.cpu_seconds,
            wall_timeout: l.timeout_ms.map(Duration::from_millis),
            cgroup: CgroupLimits {
                memory_max: l.cgroup_memory_bytes,
                cpu_percent: l.cgroup_cpu_percent,
                max_pids: l.cgroup_max_pids,
            },
        }
    }
}

/// A job as the API shows it.
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct JobView {
    pub id: i64,
    pub name: String,
    pub state: String,
    pub attempts: u32,
    pub last_error: Option<String>,
    /// Earliest start (Unix milliseconds) of a delayed job.
    #[serde(default)]
    pub run_after_ms: Option<i64>,
    /// Jobs this one waits for.
    #[serde(default)]
    pub after: Vec<i64>,
    /// "low", "normal" or "high".
    #[serde(default)]
    pub priority: String,
    #[serde(default)]
    pub group: Option<String>,
}

impl From<QueueEntry> for JobView {
    fn from(e: QueueEntry) -> Self {
        JobView {
            id: e.id,
            name: e.name,
            state: e.state,
            attempts: e.attempts,
            last_error: e.last_error,
            run_after_ms: e.run_after_ms,
            after: e.after,
            priority: priority_name(e.priority).to_string(),
            group: e.group,
        }
    }
}

pub struct Service {
    http: Option<HttpServer>,
    stop: Arc<AtomicBool>,
    runner: Option<JoinHandle<StoreResult<RunnerStats>>>,
    janitor: Option<JoinHandle<()>>,
    scheduler: Option<JoinHandle<()>>,
    listener: Option<JoinHandle<()>>,
    history_writer: Option<JoinHandle<()>>,
    /// Wakes the idle runner: a job was accepted, or it's time to stop.
    wake: Arc<Wake>,
}

/// Most reports saved in one write.
const HISTORY_BATCH: usize = 500;

/// Saves job reports until the runner is gone: waits for one, takes every
/// other report already waiting (up to `HISTORY_BATCH`), saves them in one
/// write. Under load that is many jobs per write instead of one.
fn write_history(
    history: Box<dyn HistoryStore>,
    run: RunId,
    reports: std::sync::mpsc::Receiver<JobReport>,
) {
    while let Ok(first) = reports.recv() {
        let mut batch = vec![first];
        while batch.len() < HISTORY_BATCH {
            match reports.try_recv() {
                Ok(r) => batch.push(r),
                Err(_) => break,
            }
        }
        // Twice: the first write after a database restart hits the dead
        // connection, which the pool then replaces.
        if let Err(e) = history
            .record(run, &batch)
            .or_else(|_| history.record(run, &batch))
        {
            eprintln!(
                "raed: could not save {} job reports to history: {e}",
                batch.len()
            );
        }
    }
}

/// Deletes old finished jobs now and then until `stop` is set: every half
/// retention period, but at least every minute and at most every 10 ms.
fn janitor(queue: Arc<dyn JobQueue>, retention: Duration, stop: Arc<AtomicBool>) {
    let every = (retention / 2).clamp(Duration::from_millis(10), Duration::from_secs(60));
    let mut last = std::time::Instant::now();
    while !stop.load(Ordering::SeqCst) {
        if last.elapsed() >= every {
            if let Err(e) = queue.purge_finished(retention) {
                eprintln!("raed: could not delete old jobs: {e}");
            }
            last = std::time::Instant::now();
        }
        // Short naps, so a stop isn't held up by a long wait.
        thread::sleep(Duration::from_millis(10).min(every));
    }
}

impl Service {
    pub fn start(config: ServiceConfig) -> StoreResult<Service> {
        check_exposure(&config.listen, config.token.as_deref())?;
        config.job_limits.check()?;
        let (queue, history): (Arc<dyn JobQueue>, Box<dyn HistoryStore>) = match &config.backend {
            Backend::Sqlite {
                queue_path,
                history_path,
            } => (
                Arc::new(
                    DurableQueue::open(queue_path, config.max_attempts)?
                        .with_backoff(Backoff::exponential(config.retry_backoff))
                        .with_groups(config.groups.clone()),
                ),
                Box::new(SqliteStore::open(history_path)?),
            ),
            Backend::Postgres { url, schema, lease } => (
                Arc::new(
                    PgQueue::connect(url, schema, *lease, config.max_attempts)?
                        .with_backoff(Backoff::exponential(config.retry_backoff))
                        .with_groups(config.groups.clone()),
                ),
                Box::new(PgStore::connect(url, schema)?),
            ),
        };
        let mut pool = WorkerPool::new(config.workers);
        let metrics = pool.metrics_handle();
        let run = history.start_run(config.workers, pool.scheduler_name(), "raed")?;
        let stop = Arc::new(AtomicBool::new(false));
        let wake = Arc::new(Wake::default());
        // On PostgreSQL, a job queued through another raed wakes this one at
        // once (LISTEN/NOTIFY) instead of at its next look.
        let listener = match &config.backend {
            Backend::Postgres { url, schema, .. } => {
                let wake = Arc::clone(&wake);
                Some(PgQueue::listen(
                    url,
                    schema,
                    Arc::clone(&stop),
                    move || wake.notify(),
                )?)
            }
            Backend::Sqlite { .. } => None,
        };

        // The runner hands finished jobs' reports to this thread instead of
        // writing them itself: a write took several round trips per job,
        // and every other finished job waited meanwhile.
        let (to_history, reports) = std::sync::mpsc::channel::<JobReport>();
        let history_writer = thread::Builder::new()
            .name("history".into())
            .spawn(move || write_history(history, run, reports))?;

        let runner = {
            let (queue, stop, wake) = (Arc::clone(&queue), Arc::clone(&stop), Arc::clone(&wake));
            // Claim only as many jobs as there are workers, so every claimed
            // job starts at once and "running" in the API is true. Claiming
            // more would keep workers busier between jobs, but extra jobs
            // would wait inside this process while showing "running".
            // Measured: about 1 ms of idle per job per worker (20 % slower on
            // 1 ms jobs, ~0.1 % on 1 s jobs).
            let in_flight = config.workers;
            let admission = config.admission.map(|budget| {
                let admission = ResourceAdmission::new(budget);
                match CgroupGauge::own().filter(|_| config.admission_brake) {
                    Some(gauge) => admission.with_gauge(Box::new(gauge)),
                    None => admission,
                }
            });
            thread::Builder::new()
                .name("runner".into())
                .spawn(move || {
                    let options = ServeOptions {
                        in_flight,
                        exit_when_empty: false,
                        wake: Some(&wake),
                        admission,
                    };
                    let stats = serve_queue_with(
                        &*queue,
                        &mut pool,
                        &|| stop.load(Ordering::SeqCst),
                        &mut |report| {
                            // Only if the writer died (it can't, short of a
                            // panic) would this fail; the report is then lost.
                            let _ = to_history.send(report.clone());
                        },
                        options,
                    );
                    pool.shutdown();
                    stats
                })?
        };

        let janitor = match config.retention {
            Some(retention) => {
                let (queue, stop) = (Arc::clone(&queue), Arc::clone(&stop));
                Some(
                    thread::Builder::new()
                        .name("janitor".into())
                        .spawn(move || janitor(queue, retention, stop))?,
                )
            }
            None => None,
        };

        let admission = Admission {
            max_queued: config.max_queued,
            job_limits: config.job_limits,
            groups: config.groups.clone(),
        };
        let scheduler = {
            let (queue, stop, wake) = (Arc::clone(&queue), Arc::clone(&stop), Arc::clone(&wake));
            let admission = admission.clone();
            thread::Builder::new()
                .name("scheduler".into())
                .spawn(move || scheduler(&*queue, &admission, &wake, &stop))?
        };

        let http = {
            let (stop, wake) = (Arc::clone(&stop), Arc::clone(&wake));
            let token = config.token.clone();
            let http_metrics = HttpMetrics::default();
            HttpServer::start(&config.listen, move |req| {
                let start = Instant::now();
                let response = check_access(req, token.as_deref()).unwrap_or_else(|| {
                    route(
                        req,
                        &*queue,
                        &metrics,
                        &stop,
                        &admission,
                        &http_metrics,
                        &wake,
                    )
                });
                http_metrics.observe(
                    &req.method,
                    route_of(&req.path),
                    response.status,
                    start.elapsed(),
                );
                response
            })?
        };

        Ok(Service {
            http: Some(http),
            stop,
            runner: Some(runner),
            janitor,
            scheduler: Some(scheduler),
            listener,
            history_writer: Some(history_writer),
            wake,
        })
    }

    pub fn addr(&self) -> std::net::SocketAddr {
        self.http.as_ref().unwrap().addr()
    }

    /// Asks for a graceful stop; `wait` completes it.
    pub fn stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
        self.wake.notify();
    }

    /// Waits for running jobs to finish, then shuts the API down.
    pub fn wait(mut self) -> StoreResult<RunnerStats> {
        let stats = self
            .runner
            .take()
            .unwrap()
            .join()
            .map_err(|_| "runner thread panicked")??;
        if let Some(janitor) = self.janitor.take() {
            janitor.join().map_err(|_| "janitor thread panicked")?;
        }
        if let Some(scheduler) = self.scheduler.take() {
            scheduler.join().map_err(|_| "scheduler thread panicked")?;
        }
        if let Some(listener) = self.listener.take() {
            listener.join().map_err(|_| "listener thread panicked")?;
        }
        // The runner is gone, so its sender too: the writer saves what is
        // left and ends.
        if let Some(writer) = self.history_writer.take() {
            writer.join().map_err(|_| "history thread panicked")?;
        }
        self.http.take(); // stops the HTTP server
        Ok(stats)
    }
}

/// Refuses to start in a setup where strangers could run commands: listening
/// on an address other machines can reach, with no token.
fn check_exposure(listen: &str, token: Option<&str>) -> StoreResult<()> {
    if token == Some("") {
        return Err("the token must not be empty".into());
    }
    if token.is_some() {
        return Ok(());
    }
    let addrs: Vec<SocketAddr> = listen.to_socket_addrs()?.collect();
    if addrs.is_empty() || addrs.iter().any(|a| !a.ip().is_loopback()) {
        return Err(format!(
            "refusing to listen on {listen} without a token: anyone who can reach it could \
             run commands on this machine (set a token, or listen on 127.0.0.1)"
        )
        .into());
    }
    Ok(())
}

/// Who may talk to raed, checked before any route.
///
/// - With a token: the job API needs `Authorization: Bearer <token>`. The
///   page, `/health` and `/metrics` stay open: the page can do nothing
///   without the token, and metrics are only counts.
/// - Without a token: only requests addressed to this machine. A web page
///   can point its own domain at 127.0.0.1 (DNS rebinding) and then talk to
///   raed as if it were that site; its requests still carry the site's name
///   in `Host`, so they are refused.
fn check_access(req: &Request, token: Option<&str>) -> Option<Response> {
    match token {
        Some(token) => {
            if !req.path.starts_with("/jobs") && !req.path.starts_with("/schedules") {
                return None;
            }
            let sent = req
                .header("authorization")
                .and_then(|v| v.strip_prefix("Bearer "))
                .unwrap_or("");
            if same_bytes(sent.as_bytes(), token.as_bytes()) {
                None
            } else {
                Some(Response::text(
                    401,
                    "missing or wrong token (Authorization: Bearer <token>)\n",
                ))
            }
        }
        None => match req.header("host") {
            Some(host) if !is_local_host(host) => Some(Response::text(
                403,
                "raed without a token only answers requests for localhost\n",
            )),
            _ => None,
        },
    }
}

/// Compares a sent token with the real one in time that depends only on the
/// length of what was sent: not on where the first difference is (so a
/// token can't be guessed one byte at a time by timing the answers), and
/// not on the real token's length either. Returning early when the lengths
/// differ would answer "wrong length" faster, telling an attacker how long
/// the token is. Instead every sent byte is compared (with the token
/// repeated as needed) and the length difference is folded into the result.
fn same_bytes(sent: &[u8], token: &[u8]) -> bool {
    if token.is_empty() {
        // Not reachable: raed refuses to start with an empty token.
        return false;
    }
    let mut diff = sent.len() ^ token.len();
    for (i, byte) in sent.iter().enumerate() {
        diff |= usize::from(byte ^ token[i % token.len()]);
    }
    std::hint::black_box(diff) == 0
}

/// `localhost:7878`, `127.0.0.1`, `[::1]:7878`, ... (the port is ignored).
fn is_local_host(host: &str) -> bool {
    let name = if host.starts_with('[') {
        host.split_inclusive(']').next().unwrap_or(host)
    } else {
        host.split(':').next().unwrap_or(host)
    };
    ["localhost", "127.0.0.1", "[::1]"]
        .iter()
        .any(|local| name.eq_ignore_ascii_case(local))
}

fn route(
    req: &Request,
    queue: &dyn JobQueue,
    metrics: &MetricsHandle,
    stop: &AtomicBool,
    admission: &Admission,
    http: &HttpMetrics,
    wake: &Wake,
) -> Response {
    let stopping = stop.load(Ordering::SeqCst);
    // "/jobs?state=failed&limit=50" -> path "/jobs", query "state=failed&limit=50"
    let (path, query) = req.path.split_once('?').unwrap_or((req.path.as_str(), ""));
    let result: StoreResult<Response> = match (req.method.as_str(), path) {
        ("GET", "/") => Ok(Response::html(200, UI)),
        ("GET", "/metrics") => Ok(with_service_metrics(
            metrics_route(req, metrics),
            queue,
            http,
        )),
        ("GET", "/health") if stopping => Ok(Response::text(503, "stopping\n")),
        // "ok" only if the database answers: a raed that can't reach its
        // queue accepts nothing, and a load balancer should send traffic
        // elsewhere.
        ("GET", "/health") => Ok(match queue.queued() {
            Ok(_) => Response::text(200, "ok\n"),
            Err(e) => Response::text(503, format!("database unreachable: {e}\n")),
        }),
        ("POST", _) if stopping => Ok(Response::text(503, "shutting down, not accepting jobs\n")),
        // A browser lets any web page send a "simple" POST (text/plain,
        // form data) to 127.0.0.1 without asking. Demanding JSON makes the
        // browser ask first (a CORS preflight), which raed never grants, so
        // other sites can't submit (or retry) jobs through your browser.
        ("POST", _) if !req.is_json() => Ok(Response::text(
            415,
            "send JSON (Content-Type: application/json)\n",
        )),
        ("POST", "/jobs") => submit(req, queue, admission).inspect(|r| {
            if starts_now(req) {
                wake_on_new_job(r, wake)
            }
        }),
        ("POST", _) if path.starts_with("/jobs/") && path.ends_with("/retry") => retry(
            &path["/jobs/".len()..path.len() - "/retry".len()],
            req,
            queue,
            admission.max_queued,
        )
        .inspect(|r| wake_on_new_job(r, wake)),
        ("POST", "/schedules") => add_schedule(req, queue, admission),
        ("GET", "/schedules") => list_schedules(queue),
        ("DELETE", _) if path.starts_with("/schedules/") => {
            match path["/schedules/".len()..].parse::<i64>() {
                Err(_) => Ok(Response::text(400, "schedule id must be a number\n")),
                Ok(id) => delete_schedule(id, queue),
            }
        }
        ("GET", "/jobs") => list_jobs(query, queue),
        ("GET", "/jobs/counts") => queue.counts().map(|counts| {
            Response::json(200, &counts.into_iter().collect::<BTreeMap<String, u64>>())
        }),
        // What the last finished attempt printed and used. Separate from the
        // job itself: output can be 128 KiB, the job list shouldn't be.
        ("GET", _) if path.starts_with("/jobs/") && path.ends_with("/output") => {
            job_output(&path["/jobs/".len()..path.len() - "/output".len()], queue)
        }
        ("GET", _) if path.starts_with("/jobs/") => match path["/jobs/".len()..].parse::<i64>() {
            Err(_) => Ok(Response::text(400, "job id must be a number\n")),
            Ok(id) => queue.entry(id).map(|entry| {
                entry.map_or_else(Response::not_found, |e| {
                    Response::json(200, &JobView::from(e))
                })
            }),
        },
        // Allowed while stopping: cancelling is how you end a long job that
        // holds up a graceful shutdown.
        ("DELETE", _) if path.starts_with("/jobs/") => {
            match path["/jobs/".len()..].parse::<i64>() {
                Err(_) => Ok(Response::text(400, "job id must be a number\n")),
                Ok(id) => cancel(id, queue),
            }
        }
        ("GET", _) => Ok(Response::not_found()),
        _ => Ok(Response::text(405, "method not allowed\n")),
    };
    result.unwrap_or_else(|e| Response::text(500, format!("{e}\n")))
}

/// Adds the API's request counts and the durable queue's jobs per state to
/// the pool's metrics. The pool only knows this process's jobs; the queue
/// knows every job, including the ones other `raed`s run and the ones still
/// waiting. Every state is listed, zeros too, so a series never disappears
/// from a graph. Without the database, the request counts are still there.
fn with_service_metrics(
    mut response: Response,
    queue: &dyn JobQueue,
    http: &HttpMetrics,
) -> Response {
    if response.status != 200 {
        return response;
    }
    http.render(&mut response.body, "raed");
    let counts: BTreeMap<String, u64> = match queue.counts() {
        Ok(counts) => counts.into_iter().collect(),
        Err(e) => {
            eprintln!("raed: could not count jobs for /metrics: {e}");
            return response;
        }
    };
    response.body.push_str(
        "# HELP raed_jobs Jobs in the durable queue, by state.\n# TYPE raed_jobs gauge\n",
    );
    for state in STATES {
        let n = counts.get(state).copied().unwrap_or(0);
        response
            .body
            .push_str(&format!("raed_jobs{{state=\"{state}\"}} {n}\n"));
    }
    response
}

/// A 201 means a job was just queued: wake the runner instead of letting it
/// find the job after its idle wait.
fn wake_on_new_job(response: &Response, wake: &Wake) {
    if response.status == 201 {
        wake.notify();
    }
}

/// Whether a submitted job could start at once: no delay and nothing to
/// wait for. Waking the runner for a job due in an hour only makes it claim
/// (and hold the database) for nothing.
fn starts_now(req: &Request) -> bool {
    let Ok(job) = serde_json::from_slice::<serde_json::Value>(&req.body) else {
        return false;
    };
    job["delay_ms"].as_u64().unwrap_or(0) == 0
        && job["after"].as_array().is_none_or(|after| after.is_empty())
}

/// The route a path belongs to, as a fixed label for metrics.
fn route_of(path: &str) -> &'static str {
    let path = path.split_once('?').map_or(path, |(p, _)| p);
    let Some(rest) = path.strip_prefix("/jobs/") else {
        return match path {
            "/" => "/",
            "/metrics" => "/metrics",
            "/health" => "/health",
            "/jobs" => "/jobs",
            _ => schedule_route(path),
        };
    };
    match rest.split_once('/') {
        None if rest == "counts" => "/jobs/counts",
        None => "/jobs/{id}",
        Some((_, "output")) => "/jobs/{id}/output",
        Some((_, "retry")) => "/jobs/{id}/retry",
        Some(_) => "other",
    }
}

/// The route of a path under `/schedules`, or `other`.
fn schedule_route(path: &str) -> &'static str {
    match path.strip_prefix("/schedules") {
        Some("") => "/schedules",
        Some(rest) if rest.starts_with('/') && !rest[1..].contains('/') => "/schedules/{id}",
        _ => "other",
    }
}

fn priority_name(p: Priority) -> &'static str {
    match p {
        Priority::Low => "low",
        Priority::Normal => "normal",
        Priority::High => "high",
    }
}

/// Largest page `GET /jobs?limit=` returns.
const MAX_PAGE: usize = 1000;
const STATES: [&str; 5] = ["queued", "running", "done", "failed", "cancelled"];

/// `GET /jobs[?state=S&limit=N&order=oldest|newest&after=ID]`. No parameters:
/// every job, oldest first. Unknown or invalid parameters are refused.
fn list_jobs(query: &str, queue: &dyn JobQueue) -> StoreResult<Response> {
    let mut filter = ListFilter::default();
    for pair in query.split('&').filter(|p| !p.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        let ok = match key {
            "state" if STATES.contains(&value) => {
                filter.state = Some(value.to_string());
                true
            }
            "limit" => match value.parse::<usize>() {
                Ok(n) if (1..=MAX_PAGE).contains(&n) => {
                    filter.limit = Some(n);
                    true
                }
                _ => false,
            },
            "order" if value == "oldest" || value == "newest" => {
                filter.newest_first = value == "newest";
                true
            }
            "after" => value
                .parse::<i64>()
                .map(|id| filter.after = Some(id))
                .is_ok(),
            _ => false,
        };
        if !ok {
            return Ok(Response::text(
                400,
                format!(
                    "bad parameter {pair:?}: use state=<{}>, limit=1..{MAX_PAGE}, \
                     order=oldest|newest, after=<job id>\n",
                    STATES.join("|")
                ),
            ));
        }
    }
    let jobs: Vec<JobView> = queue
        .list(&filter)?
        .into_iter()
        .map(JobView::from)
        .collect();
    Ok(Response::json(200, &jobs))
}

/// `GET /jobs/{id}/output`: 200 with stdout, stderr and what the last
/// finished attempt used; 404 if the job doesn't exist or hasn't finished
/// an attempt yet.
fn job_output(id: &str, queue: &dyn JobQueue) -> StoreResult<Response> {
    let Ok(id) = id.parse::<i64>() else {
        return Ok(Response::text(400, "job id must be a number\n"));
    };
    Ok(match queue.output(id)? {
        Some(output) => Response::json(200, &output),
        None if queue.entry(id)?.is_some() => {
            Response::text(404, "no attempt of this job has finished yet\n")
        }
        None => Response::not_found(),
    })
}

/// The `Idempotency-Key` header, if any, or the 400 for a bad one.
fn idempotency_key(req: &Request) -> Result<Option<&str>, Response> {
    let key = req.header("idempotency-key");
    if key.is_some_and(|k| k.is_empty() || k.len() > MAX_KEY_LEN) {
        return Err(Response::text(
            400,
            format!("Idempotency-Key must be 1 to {MAX_KEY_LEN} characters\n"),
        ));
    }
    Ok(key)
}

/// `Retry-After` sent with "queue full".
const QUEUE_FULL_RETRY_SECS: u32 = 5;

/// Longest `Idempotency-Key` accepted.
const MAX_KEY_LEN: usize = 200;

/// A job description that passed every check, ready for the queue.
struct Prepared {
    name: String,
    spec: ProcessSpec,
    priority: Priority,
    group: Option<String>,
    delay: Option<Duration>,
    after: Vec<i64>,
}

impl Prepared {
    fn options<'a>(&'a self, key: Option<&'a str>) -> EnqueueOptions<'a> {
        EnqueueOptions {
            key,
            delay: self.delay,
            after: &self.after,
            priority: self.priority,
            group: self.group.as_deref(),
        }
    }
}

/// The checks every job goes through, whether it comes from `POST /jobs`
/// or from a schedule: names, delay, priority, group, dependencies, and the
/// service-wide limits (applied when the job is queued, so a schedule always
/// follows the limits in force). `Err` is the 400 to answer.
fn prepare(
    job: SubmitJob,
    queue: &dyn JobQueue,
    admission: &Admission,
) -> StoreResult<Result<Prepared, Response>> {
    if job.name.is_empty() || job.program.is_empty() {
        return Ok(Err(Response::text(
            400,
            "name and program must not be empty\n",
        )));
    }
    if job.delay_ms.is_some_and(|d| d > MAX_DELAY_MS) {
        return Ok(Err(Response::text(
            400,
            format!("delay_ms must be at most {MAX_DELAY_MS} (30 days)\n"),
        )));
    }
    let priority = match job.priority.as_deref() {
        None | Some("normal") => Priority::Normal,
        Some("low") => Priority::Low,
        Some("high") => Priority::High,
        Some(other) => {
            return Ok(Err(Response::text(
                400,
                format!("priority must be low, normal or high, not {other:?}\n"),
            )));
        }
    };
    // Only groups the operator defined: a job can't invent an unlimited
    // one, and a typo isn't silently a new group.
    if let Some(group) = &job.group
        && !admission.groups.contains_key(group)
    {
        let known: Vec<&str> = admission.groups.keys().map(String::as_str).collect();
        return Ok(Err(Response::text(
            400,
            format!(
                "unknown group {group:?}; this raed has: {}\n",
                if known.is_empty() {
                    "none".to_string()
                } else {
                    known.join(", ")
                }
            ),
        )));
    }
    if job.after.len() > MAX_DEPENDENCIES {
        return Ok(Err(Response::text(
            400,
            format!("a job may wait for at most {MAX_DEPENDENCIES} jobs\n"),
        )));
    }
    let mut after = job.after.clone();
    after.sort_unstable();
    after.dedup();
    if after.len() != job.after.len() {
        return Ok(Err(Response::text(
            400,
            "a job is listed twice in \"after\"\n",
        )));
    }
    // Only existing jobs: a new job can then never be part of a cycle.
    for &dep in &after {
        if queue.entry(dep)?.is_none() {
            return Ok(Err(Response::text(
                400,
                format!("job {dep} in \"after\" doesn't exist\n"),
            )));
        }
    }
    let mut limits: ProcessLimits = job.limits.into();
    if let Err(too_much) = admission.job_limits.apply(&mut limits) {
        return Ok(Err(Response::text(400, too_much)));
    }
    Ok(Ok(Prepared {
        name: job.name,
        spec: ProcessSpec {
            program: job.program,
            args: job.args,
            limits,
        },
        priority,
        group: job.group,
        delay: job.delay_ms.map(Duration::from_millis),
        after,
    }))
}

/// `POST /jobs`. With an `Idempotency-Key` header, sending the same request
/// again (say, after a timeout, not knowing whether the first one arrived)
/// creates nothing new: 201 the first time, then 200 with the same id.
///
/// 503 with `Retry-After` while `max_queued` jobs are waiting: the client
/// learns at once that it must slow down, instead of the queue (and every
/// job's wait) growing without end. A job with a key that was accepted
/// before is refused too while the queue is full; asking again later
/// returns its id.
fn submit(req: &Request, queue: &dyn JobQueue, admission: &Admission) -> StoreResult<Response> {
    let key = match idempotency_key(req) {
        Ok(key) => key,
        Err(bad) => return Ok(bad),
    };
    let job: SubmitJob = match serde_json::from_slice(&req.body) {
        Ok(job) => job,
        Err(e) => return Ok(Response::text(400, format!("invalid job: {e}\n"))),
    };
    let job = match prepare(job, queue, admission)? {
        Ok(job) => job,
        Err(bad) => return Ok(bad),
    };
    // Checked last, so a broken request gets its 400 even when full.
    if let Some(full) = queue_full(queue, admission.max_queued)? {
        return Ok(full);
    }
    let done = queue.enqueue_with(&job.name, &job.spec, job.options(key))?;
    #[derive(Serialize)]
    struct Created {
        id: i64,
    }
    let status = if done.created { 201 } else { 200 };
    Ok(Response::json(status, &Created { id: done.id }))
}

/// The 503 to send instead of queueing a job, if `max_queued` are waiting.
fn queue_full(queue: &dyn JobQueue, max_queued: Option<u64>) -> StoreResult<Option<Response>> {
    let Some(max) = max_queued else {
        return Ok(None);
    };
    let waiting = queue.queued()?;
    Ok((waiting >= max).then(|| {
        Response::text(
            503,
            format!("queue full: {waiting} jobs waiting (limit {max}), try again later\n"),
        )
        .retry_after(QUEUE_FULL_RETRY_SECS)
    }))
}

/// `POST /jobs/{id}/retry`: runs a failed or cancelled job again as a new
/// job. 201 and the new id; 409 if the job is queued, running or done; 404
/// if there is no such job. The old job keeps its error and output.
fn retry(
    id: &str,
    req: &Request,
    queue: &dyn JobQueue,
    max_queued: Option<u64>,
) -> StoreResult<Response> {
    let Ok(id) = id.parse::<i64>() else {
        return Ok(Response::text(400, "job id must be a number\n"));
    };
    let key = match idempotency_key(req) {
        Ok(key) => key,
        Err(bad) => return Ok(bad),
    };
    if let Some(full) = queue_full(queue, max_queued)? {
        return Ok(full);
    }
    #[derive(Serialize)]
    struct Created {
        id: i64,
        retry_of: i64,
    }
    let created = |status, new| {
        Response::json(
            status,
            &Created {
                id: new,
                retry_of: id,
            },
        )
    };
    Ok(match queue.retry_keyed(id, key)? {
        RetryOutcome::Queued(new) => created(201, new),
        // Same key as an earlier request: that request's job, nothing new.
        RetryOutcome::Existing(job) => created(200, job),
        RetryOutcome::NotRetryable(state) => Response::text(
            409,
            format!("job {id} is {state}; only failed or cancelled jobs can be retried\n"),
        ),
        RetryOutcome::NotFound => Response::not_found(),
    })
}

/// `DELETE /jobs/{id}`:
/// - 200 and the job (state `cancelled`): it was queued and will never run.
/// - 202 and the job (state `running`): its runner will kill it within a
///   moment; `GET /jobs/{id}` shows `cancelled` once it has.
/// - 409: it had already finished. 404: no such job.
fn cancel(id: i64, queue: &dyn JobQueue) -> StoreResult<Response> {
    let status = match queue.cancel(id)? {
        CancelOutcome::Cancelled => 200,
        CancelOutcome::Requested => 202,
        CancelOutcome::AlreadyFinished(state) => {
            return Ok(Response::text(409, format!("job {id} already {state}\n")));
        }
        CancelOutcome::NotFound => return Ok(Response::not_found()),
    };
    Ok(match queue.entry(id)? {
        Some(e) => Response::json(status, &JobView::from(e)),
        None => Response::not_found(),
    })
}

/// How often the scheduler looks for due runs.
const SCHEDULE_TICK: Duration = Duration::from_secs(1);
/// Longest interval a schedule may have: a year.
const MAX_EVERY_SECS: u64 = 366 * 24 * 3600;

/// Body of `POST /schedules`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewSchedule {
    /// Run every this many seconds.
    pub every_secs: u64,
    /// First run (Unix milliseconds); default: now.
    #[serde(default)]
    pub start_ms: Option<i64>,
    /// The job, as for `POST /jobs` (without `delay_ms` and `after`).
    pub job: serde_json::Value,
}

/// A schedule as the API shows it.
#[derive(Debug, Serialize, Deserialize, PartialEq)]
pub struct ScheduleView {
    pub id: i64,
    pub name: String,
    pub every_secs: u64,
    pub start_ms: i64,
    /// Due time of the last run queued; `None` before the first.
    pub last_run_ms: Option<i64>,
    pub job: serde_json::Value,
}

impl From<Schedule> for ScheduleView {
    fn from(s: Schedule) -> Self {
        ScheduleView {
            id: s.id,
            name: s.name,
            every_secs: (s.every_ms / 1000) as u64,
            start_ms: s.anchor_ms,
            last_run_ms: s.last_due_ms,
            job: serde_json::from_str(&s.job).unwrap_or(serde_json::Value::Null),
        }
    }
}

/// `POST /schedules`: 201 and the schedule. The job is checked like
/// `POST /jobs` now, and again each time a run is queued.
fn add_schedule(
    req: &Request,
    queue: &dyn JobQueue,
    admission: &Admission,
) -> StoreResult<Response> {
    let new: NewSchedule = match serde_json::from_slice(&req.body) {
        Ok(new) => new,
        Err(e) => return Ok(Response::text(400, format!("invalid schedule: {e}\n"))),
    };
    if !(1..=MAX_EVERY_SECS).contains(&new.every_secs) {
        return Ok(Response::text(
            400,
            format!("every_secs must be 1 to {MAX_EVERY_SECS} (a year)\n"),
        ));
    }
    let job: SubmitJob = match serde_json::from_value(new.job.clone()) {
        Ok(job) => job,
        Err(e) => return Ok(Response::text(400, format!("invalid job: {e}\n"))),
    };
    if job.delay_ms.is_some() || !job.after.is_empty() {
        return Ok(Response::text(
            400,
            "a scheduled job can't have delay_ms or after\n",
        ));
    }
    let job = match prepare(job, queue, admission)? {
        Ok(job) => job,
        Err(bad) => return Ok(bad),
    };
    let schedule = queue.add_schedule(
        &job.name,
        &new.job.to_string(),
        Duration::from_secs(new.every_secs),
        new.start_ms,
    )?;
    Ok(Response::json(201, &ScheduleView::from(schedule)))
}

/// `GET /schedules`: every schedule, oldest first.
fn list_schedules(queue: &dyn JobQueue) -> StoreResult<Response> {
    let all: Vec<ScheduleView> = queue
        .schedules()?
        .into_iter()
        .map(ScheduleView::from)
        .collect();
    Ok(Response::json(200, &all))
}

/// `DELETE /schedules/{id}`: 200, or 404. Jobs it already queued stay.
fn delete_schedule(id: i64, queue: &dyn JobQueue) -> StoreResult<Response> {
    Ok(if queue.delete_schedule(id)? {
        Response::text(200, format!("schedule {id} deleted\n"))
    } else {
        Response::not_found()
    })
}

/// Queues the due runs of every schedule, about once a second, until
/// `stop`. Several `raed`s may do this on one queue at once: each run is
/// queued with the idempotency key `schedule:{id}:{due}`, so the database
/// keeps one, and `advance_schedule` lets only one of them record it. No
/// leader is needed. A run is queued before it is recorded: a crash in
/// between queues it again next time, which the key turns into nothing.
fn scheduler(queue: &dyn JobQueue, admission: &Admission, wake: &Wake, stop: &AtomicBool) {
    let mut last = Instant::now() - SCHEDULE_TICK;
    while !stop.load(Ordering::SeqCst) {
        if last.elapsed() >= SCHEDULE_TICK {
            if let Err(e) = queue_due_runs(queue, admission, wake) {
                eprintln!("raed: could not run schedules: {e}");
            }
            last = Instant::now();
        }
        // Short naps, so a stop isn't held up.
        thread::sleep(Duration::from_millis(20));
    }
}

/// One look at the schedules. Returns how many runs were queued.
fn queue_due_runs(queue: &dyn JobQueue, admission: &Admission, wake: &Wake) -> StoreResult<usize> {
    let mut queued = 0;
    for (schedule, due) in queue.due_schedules()? {
        if queue_run(queue, admission, &schedule, due)? {
            queued += 1;
            wake.notify();
        }
    }
    Ok(queued)
}

/// Queues the run of `schedule` due at `due` and records it. True if a job
/// was created (false: another runner had queued it, the queue is full, or
/// the job no longer passes the checks).
fn queue_run(
    queue: &dyn JobQueue,
    admission: &Admission,
    schedule: &Schedule,
    due: i64,
) -> StoreResult<bool> {
    let checked = serde_json::from_str::<SubmitJob>(&schedule.job)
        .map_err(|e| e.to_string())
        .and_then(|job| match prepare(job, queue, admission) {
            Ok(Ok(job)) => Ok(job),
            Ok(Err(bad)) => Err(bad.body.trim().to_string()),
            Err(e) => Err(e.to_string()),
        });
    let created = match checked {
        // The queue is full: try again next time, still due.
        Ok(_) if queue_full(queue, admission.max_queued)?.is_some() => return Ok(false),
        Ok(job) => {
            let key = format!("schedule:{}:{due}", schedule.id);
            queue
                .enqueue_with(&job.name, &job.spec, job.options(Some(&key)))?
                .created
        }
        // The job no longer passes the checks (say, its group was removed):
        // skip this run, said once per run, not every second.
        Err(why) => {
            eprintln!("raed: schedule {} skipped a run: {why}", schedule.id);
            false
        }
    };
    queue.advance_schedule(schedule.id, due)?;
    Ok(created)
}

/// Makes SIGINT (Ctrl+C) and SIGTERM set the returned flag instead of
/// killing the process, so the program can shut down gracefully.
pub fn stop_on_signals() -> &'static AtomicBool {
    static STOP: AtomicBool = AtomicBool::new(false);
    extern "C" fn on_signal(_: libc::c_int) {
        // Only async-signal-safe work is allowed here: an atomic store is.
        STOP.store(true, Ordering::SeqCst);
    }
    // SAFETY: the handler only performs an atomic store.
    unsafe {
        libc::signal(libc::SIGINT, on_signal as *const () as libc::sighandler_t);
        libc::signal(libc::SIGTERM, on_signal as *const () as libc::sighandler_t);
    }
    &STOP
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_token_matches_only_itself_whatever_the_length_sent() {
        let token = b"s3cret-token";
        assert!(same_bytes(token, token));
        for wrong in [
            &b""[..],
            b"s",
            b"s3cret-toke",          // a prefix
            b"s3cret-tokenX",        // one byte more
            b"s3cret-tokens3cret-t", // the token repeated: equal byte by byte
            b"s3cret-tokem",         // last byte differs
            b"x3cret-token",         // first byte differs
        ] {
            assert!(
                !same_bytes(wrong, token),
                "{:?}",
                String::from_utf8_lossy(wrong)
            );
        }
    }

    /// The race the idempotency key exists for: two raeds both read "run
    /// due at T" before either has recorded it, then both queue it.
    #[test]
    fn two_runners_that_both_see_a_due_run_queue_it_once() {
        let path = std::env::temp_dir().join(format!("rae-sched-race-{}.db", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let (a, b) = (
            DurableQueue::open(&path, 1).unwrap(),
            DurableQueue::open(&path, 1).unwrap(),
        );
        let admission = Admission {
            max_queued: None,
            job_limits: JobLimits::default(),
            groups: GroupLimits::new(),
        };
        let past = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
            - 500;
        a.add_schedule(
            "tick",
            r#"{"name":"tick","program":"true"}"#,
            Duration::from_secs(3600),
            Some(past),
        )
        .unwrap();
        let (seen_a, seen_b) = (a.due_schedules().unwrap(), b.due_schedules().unwrap());
        assert_eq!((seen_a.len(), seen_b.len()), (1, 1), "both see the run");
        let created = [
            queue_run(&a, &admission, &seen_a[0].0, seen_a[0].1).unwrap(),
            queue_run(&b, &admission, &seen_b[0].0, seen_b[0].1).unwrap(),
        ];
        assert_eq!(created, [true, false]);
        assert_eq!(a.queued().unwrap(), 1, "one job, not two");
        let _ = std::fs::remove_file(&path);
    }
}
