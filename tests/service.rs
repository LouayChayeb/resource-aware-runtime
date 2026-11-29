use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

use runtime::measure::http::{get, post};
use runtime::service::{Backend, JobView, Service, ServiceConfig};
use runtime::store::postgres::database_url;
use runtime::{HistoryStore, PgStore, SqliteStore};

fn config(name: &str) -> ServiceConfig {
    let dir: PathBuf =
        std::env::temp_dir().join(format!("rae-service-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    ServiceConfig {
        listen: "127.0.0.1:0".into(),
        backend: Backend::Sqlite {
            queue_path: dir.join("queue.db"),
            history_path: dir.join("history.db"),
        },
        workers: 2,
        max_attempts: 2,
        token: None,
        retry_backoff: Duration::ZERO,
        retention: None,
        max_queued: None,
        job_limits: Default::default(),
        groups: Default::default(),
        admission: None,
        admission_brake: false,
    }
}

fn history_path(cfg: &ServiceConfig) -> PathBuf {
    match &cfg.backend {
        Backend::Sqlite { history_path, .. } => history_path.clone(),
        Backend::Postgres { .. } => unreachable!(),
    }
}

fn jobs(service: &Service) -> Vec<JobView> {
    let (status, body) = get(service.addr(), "/jobs").unwrap();
    assert_eq!(status, "HTTP/1.1 200 OK");
    serde_json::from_str(&body).unwrap()
}

/// Polls until no job is queued or running.
fn wait_until_settled(service: &Service) -> Vec<JobView> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let all = jobs(service);
        if all.iter().all(|j| j.state == "done" || j.state == "failed") {
            return all;
        }
        assert!(Instant::now() < deadline, "jobs never finished: {all:?}");
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn jobs_submitted_over_http_run_and_are_recorded() {
    let cfg = config("e2e");
    let service = Service::start(cfg.clone()).unwrap();
    let addr = service.addr();

    for i in 0..5 {
        let body = format!(r#"{{"name":"echo {i}","program":"echo","args":["{i}"]}}"#);
        let (status, created) = post(addr, "/jobs", &body).unwrap();
        assert_eq!(status, "HTTP/1.1 201 Created", "{created}");
        assert!(created.contains("\"id\""));
    }
    let failing =
        r#"{"name":"fails","program":"sh","args":["-c","exit 9"],"limits":{"timeout_ms":5000}}"#;
    assert_eq!(
        post(addr, "/jobs", failing).unwrap().0,
        "HTTP/1.1 201 Created"
    );

    // Bad requests are refused without touching the queue.
    assert_eq!(
        post(addr, "/jobs", "not json").unwrap().0,
        "HTTP/1.1 400 Bad Request"
    );
    let unknown_field = r#"{"name":"x","program":"true","colour":"red"}"#;
    assert_eq!(
        post(addr, "/jobs", unknown_field).unwrap().0,
        "HTTP/1.1 400 Bad Request"
    );
    assert_eq!(get(addr, "/nowhere").unwrap().0, "HTTP/1.1 404 Not Found");
    assert_eq!(
        get(addr, "/jobs/abc").unwrap().0,
        "HTTP/1.1 400 Bad Request"
    );

    let all = wait_until_settled(&service);
    assert_eq!(all.len(), 6);
    assert_eq!(all.iter().filter(|j| j.state == "done").count(), 5);
    let failed = all.iter().find(|j| j.name == "fails").unwrap();
    assert_eq!((failed.state.as_str(), failed.attempts), ("failed", 2));
    assert_eq!(failed.last_error.as_deref(), Some("exited with code 9"));

    let (status, one) = get(addr, &format!("/jobs/{}", all[0].id)).unwrap();
    assert_eq!(status, "HTTP/1.1 200 OK");
    assert_eq!(serde_json::from_str::<JobView>(&one).unwrap(), all[0]);

    let (_, metrics) = get(addr, "/metrics").unwrap();
    assert!(metrics.contains("runtime_jobs_finished_total{outcome=\"completed\"} 5"));
    assert!(metrics.contains("runtime_jobs_finished_total{outcome=\"failed\"} 2"));
    // The durable queue's view, every state listed (zeros too).
    for line in [
        "raed_jobs{state=\"queued\"} 0",
        "raed_jobs{state=\"running\"} 0",
        "raed_jobs{state=\"done\"} 5",
        "raed_jobs{state=\"failed\"} 1",
        "raed_jobs{state=\"cancelled\"} 0",
        "# TYPE raed_jobs gauge",
        // The API's own requests, by route template (never raw ids).
        "raed_http_requests_total{method=\"POST\",route=\"/jobs\",status=\"201\"} 6",
        "raed_http_requests_total{method=\"POST\",route=\"/jobs\",status=\"400\"} 2",
        "raed_http_requests_total{method=\"GET\",route=\"other\",status=\"404\"} 1",
        "raed_http_requests_total{method=\"GET\",route=\"/jobs/{id}\",status=\"400\"} 1",
        "raed_http_requests_total{method=\"GET\",route=\"/jobs/{id}\",status=\"200\"} 1",
        "# TYPE raed_http_request_seconds histogram",
    ] {
        assert!(metrics.contains(line), "{line} missing in:\n{metrics}");
    }
    assert_eq!(
        get(addr, "/health").unwrap(),
        ("HTTP/1.1 200 OK".into(), "ok\n".into())
    );

    service.stop();
    let stats = service.wait().unwrap();
    assert_eq!((stats.succeeded, stats.failed_attempts), (5, 2));

    // Every attempt is in the history database.
    let history = SqliteStore::open(history_path(&cfg)).unwrap();
    let run = history.runs().unwrap()[0].0;
    assert_eq!(
        history.outcome_counts(run).unwrap(),
        [("completed".to_string(), 5), ("failed".to_string(), 2)]
    );
}

#[test]
fn stopping_lets_running_jobs_finish_and_keeps_queued_ones() {
    let cfg = ServiceConfig {
        workers: 1,
        ..config("drain")
    };
    let service = Service::start(cfg.clone()).unwrap();
    let addr = service.addr();
    let slow = r#"{"name":"slow","program":"sleep","args":["0.5"]}"#;
    post(addr, "/jobs", slow).unwrap();
    post(addr, "/jobs", slow).unwrap();
    post(addr, "/jobs", slow).unwrap();

    // Wait until the first job runs, then stop.
    let deadline = Instant::now() + Duration::from_secs(10);
    while !jobs(&service).iter().any(|j| j.state == "running") {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(10));
    }
    service.stop();
    assert_eq!(
        get(addr, "/health").unwrap().0,
        "HTTP/1.1 503 Service Unavailable"
    );
    assert_eq!(
        post(addr, "/jobs", slow).unwrap().0,
        "HTTP/1.1 503 Service Unavailable"
    );
    let stats = service.wait().unwrap();
    assert!(stats.succeeded >= 1, "the running job finished: {stats:?}");

    // Restarting picks up what was still queued.
    let again = Service::start(cfg).unwrap();
    let all = wait_until_settled(&again);
    assert_eq!(all.len(), 3);
    assert!(all.iter().all(|j| j.state == "done"), "{all:?}");
    again.stop();
    again.wait().unwrap();
}

/// Two services on one PostgreSQL schema: jobs submitted to one are shared
/// out between both. Needs ./scripts/postgres.sh up; skips without it.
#[test]
fn two_services_share_one_postgres_queue() {
    let url = database_url();
    let schema = format!("svc_{}", std::process::id());
    let pg = |listen: &str| ServiceConfig {
        listen: listen.into(),
        backend: Backend::Postgres {
            url: url.clone(),
            schema: schema.clone(),
            lease: Duration::from_secs(30),
        },
        workers: 2,
        max_attempts: 2,
        token: None,
        retry_backoff: Duration::ZERO,
        retention: None,
        max_queued: None,
        job_limits: Default::default(),
        groups: Default::default(),
        admission: None,
        admission_brake: false,
    };
    let a = match Service::start(pg("127.0.0.1:0")) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("skipped: no PostgreSQL ({e}); start it with ./scripts/postgres.sh up");
            return;
        }
    };
    let b = Service::start(pg("127.0.0.1:0")).unwrap();

    // Everything goes to ;  only learns about the jobs through the queue.
    for i in 0..20 {
        let body = format!(r#"{{"name":"job {i}","program":"sleep","args":["0.05"]}}"#);
        assert_eq!(
            post(a.addr(), "/jobs", &body).unwrap().0,
            "HTTP/1.1 201 Created"
        );
    }
    let all = wait_until_settled(&b); // b sees the shared queue too
    assert_eq!(all.len(), 20);
    assert!(all.iter().all(|j| j.state == "done"));

    a.stop();
    b.stop();
    let (sa, sb) = (a.wait().unwrap(), b.wait().unwrap());
    assert_eq!(sa.succeeded + sb.succeeded, 20);
    assert!(
        sa.succeeded > 0 && sb.succeeded > 0,
        "both ran jobs: {sa:?} {sb:?}"
    );

    let history = PgStore::connect(&url, &schema).unwrap();
    let runs = history.runs().unwrap();
    assert_eq!(runs.len(), 2, "one run per service");
    assert_eq!(runs.iter().map(|r| r.2).sum::<u64>(), 20);
    history.drop_schema().unwrap();
}

#[test]
fn jobs_can_be_cancelled_over_http_even_while_stopping() {
    use runtime::measure::http::request;
    let cfg = ServiceConfig {
        workers: 1,
        ..config("cancel")
    };
    let service = Service::start(cfg).unwrap();
    let addr = service.addr();
    let long = r#"{"name":"long","program":"sleep","args":["30"]}"#;
    let id = |body: &str| {
        serde_json::from_str::<serde_json::Value>(body).unwrap()["id"]
            .as_i64()
            .unwrap()
    };
    // One worker: one job runs, the other two wait in the queue. "running"
    // must mean running: never more running jobs than workers.
    let running = id(&post(addr, "/jobs", long).unwrap().1);
    let queued = id(&post(addr, "/jobs", long).unwrap().1);
    let also_queued = id(&post(addr, "/jobs", long).unwrap().1);
    let delete = |id: i64| request(addr, "DELETE", &format!("/jobs/{id}"), "").unwrap();
    let state = |id: i64| {
        let (_, body) = get(addr, &format!("/jobs/{id}")).unwrap();
        serde_json::from_str::<JobView>(&body).unwrap().state
    };

    let deadline = Instant::now() + Duration::from_secs(10);
    while state(running) != "running" {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(10));
    }
    thread::sleep(Duration::from_millis(100)); // give the runner time to over-claim, if it would
    let running_now = jobs(&service)
        .iter()
        .filter(|j| j.state == "running")
        .count();
    assert_eq!(
        running_now, 1,
        "one worker, so exactly one job may say running"
    );
    assert_eq!(
        (state(queued), state(also_queued)),
        ("queued".into(), "queued".into())
    );

    // Queued: cancelled at once.
    for id in [queued, also_queued] {
        let (status, body) = delete(id);
        assert_eq!(status, "HTTP/1.1 200 OK");
        assert_eq!(
            serde_json::from_str::<JobView>(&body).unwrap().state,
            "cancelled"
        );
    }

    // Without the cancel, this stop would wait 30 s for the running job.
    service.stop();
    let (status, body) = delete(running);
    assert_eq!(status, "HTTP/1.1 202 Accepted");
    assert_eq!(
        serde_json::from_str::<JobView>(&body).unwrap().state,
        "running"
    );
    while state(running) != "cancelled" {
        assert!(Instant::now() < deadline, "never killed");
        thread::sleep(Duration::from_millis(10));
    }

    assert_eq!(delete(running).0, "HTTP/1.1 409 Conflict");
    assert_eq!(delete(999).0, "HTTP/1.1 404 Not Found");
    assert_eq!(
        request(addr, "DELETE", "/jobs/abc", "").unwrap().0,
        "HTTP/1.1 400 Bad Request"
    );

    // The killed job is counted as cancelled, not as a failure. (The two
    // queued ones never ran, so they aren't "finished" runs at all.)
    let (_, metrics) = get(addr, "/metrics").unwrap();
    assert!(
        metrics.contains("runtime_jobs_finished_total{outcome=\"cancelled\"} 1"),
        "{metrics}"
    );
    assert!(metrics.contains("runtime_jobs_finished_total{outcome=\"failed\"} 0"));

    let stopped = Instant::now();
    let stats = service.wait().unwrap();
    let took = stopped.elapsed();
    assert_eq!((stats.cancelled, stats.succeeded), (1, 0), "{stats:?}");
    assert!(
        took < Duration::from_secs(5),
        "stopping took {took:?} after the job was cancelled: {stats:?}"
    );
}

#[test]
fn the_web_page_is_served_and_other_sites_cannot_submit_jobs() {
    use runtime::measure::http::request;
    let service = Service::start(config("ui")).unwrap();
    let addr = service.addr();

    let (status, page) = get(addr, "/").unwrap();
    assert_eq!(status, "HTTP/1.1 200 OK");
    assert!(page.contains("<title>raed</title>"));
    // The page only talks to the JSON API (submits go to one of these two).
    assert!(page.contains("every ? \"/schedules\" : \"/jobs\""));

    // A web page on another site can make the browser send these without
    // asking first ("simple" requests). They must not create jobs.
    let job = r#"{"name":"from another site","program":"true"}"#;
    for content_type in [
        "text/plain",
        "application/x-www-form-urlencoded",
        "multipart/form-data",
    ] {
        let raw = format!(
            "POST /jobs HTTP/1.1\r\nHost: {addr}\r\nContent-Type: {content_type}\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{job}",
            job.len()
        );
        let mut stream = std::net::TcpStream::connect(addr).unwrap();
        std::io::Write::write_all(&mut stream, raw.as_bytes()).unwrap();
        let mut answer = String::new();
        std::io::Read::read_to_string(&mut stream, &mut answer).unwrap();
        assert!(
            answer.starts_with("HTTP/1.1 415 Unsupported Media Type"),
            "{content_type}: {answer}"
        );
    }
    assert!(jobs(&service).is_empty(), "no job was created");

    // JSON, with or without a charset, is accepted.
    assert_eq!(
        request(addr, "POST", "/jobs", job).unwrap().0,
        "HTTP/1.1 201 Created"
    );
    service.stop();
    service.wait().unwrap();
}

/// Sends one raw HTTP request with the given extra header lines and returns
/// the status line.
fn status_of(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    headers: &str,
    body: &str,
) -> String {
    raw_request(addr, method, path, headers, body)
        .lines()
        .next()
        .unwrap_or("")
        .to_string()
}

/// Sends one raw HTTP request; returns the whole answer, headers included.
fn raw_request(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    headers: &str,
    body: &str,
) -> String {
    use std::io::{Read, Write};
    let mut stream = std::net::TcpStream::connect(addr).unwrap();
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\n{headers}Content-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    answer
}

#[test]
fn a_token_protects_the_job_api() {
    let cfg = ServiceConfig {
        token: Some("s3cret".into()),
        ..config("token")
    };
    let service = Service::start(cfg).unwrap();
    let addr = service.addr();
    let host = format!("Host: {addr}\r\n");
    let job = r#"{"name":"hello","program":"true"}"#;

    for (headers, expected) in [
        (host.clone(), "HTTP/1.1 401 Unauthorized"),
        (
            format!("{host}Authorization: Bearer wrong\r\n"),
            "HTTP/1.1 401 Unauthorized",
        ),
        (
            format!("{host}Authorization: Bearer s3cre\r\n"),
            "HTTP/1.1 401 Unauthorized",
        ),
        (
            format!("{host}Authorization: s3cret\r\n"),
            "HTTP/1.1 401 Unauthorized",
        ),
        (
            format!("{host}Authorization: Bearer s3cret\r\n"),
            "HTTP/1.1 200 OK",
        ),
    ] {
        assert_eq!(
            status_of(addr, "GET", "/jobs", &headers, ""),
            expected,
            "{headers:?}"
        );
    }
    assert_eq!(
        status_of(addr, "POST", "/jobs", &host, job),
        "HTTP/1.1 401 Unauthorized"
    );
    assert_eq!(
        status_of(addr, "DELETE", "/jobs/1", &host, ""),
        "HTTP/1.1 401 Unauthorized"
    );
    let ok = format!("{host}Authorization: Bearer s3cret\r\n");
    assert_eq!(
        status_of(addr, "POST", "/jobs", &ok, job),
        "HTTP/1.1 201 Created"
    );

    // The page, health and metrics stay open: they show nothing secret.
    for path in ["/", "/health", "/metrics"] {
        assert_eq!(
            status_of(addr, "GET", path, &host, ""),
            "HTTP/1.1 200 OK",
            "{path}"
        );
    }
    // With a token, any Host is fine: the token is the protection.
    assert_eq!(
        status_of(
            addr,
            "GET",
            "/jobs",
            "Host: raed.example\r\nAuthorization: Bearer s3cret\r\n",
            ""
        ),
        "HTTP/1.1 200 OK"
    );
    service.stop();
    service.wait().unwrap();
}

#[test]
fn without_a_token_only_requests_for_localhost_are_served() {
    let service = Service::start(config("local-only")).unwrap();
    let addr = service.addr();
    let port = addr.port();
    for host in [
        format!("127.0.0.1:{port}"),
        format!("localhost:{port}"),
        format!("LOCALHOST:{port}"),
        "[::1]:7878".to_string(),
        "localhost".to_string(),
    ] {
        assert_eq!(
            status_of(addr, "GET", "/jobs", &format!("Host: {host}\r\n"), ""),
            "HTTP/1.1 200 OK",
            "{host}"
        );
    }
    // A site that pointed its own name at 127.0.0.1 (DNS rebinding).
    for host in [
        format!("evil.example:{port}"),
        "localhost.evil.example".to_string(),
        "127.0.0.1.evil.example".to_string(),
    ] {
        assert_eq!(
            status_of(addr, "GET", "/jobs", &format!("Host: {host}\r\n"), ""),
            "HTTP/1.1 403 Forbidden",
            "{host}"
        );
    }
    service.stop();
    service.wait().unwrap();
}

#[test]
fn raed_refuses_to_listen_publicly_without_a_token() {
    let public = ServiceConfig {
        listen: "0.0.0.0:0".into(),
        ..config("public")
    };
    let err = Service::start(public.clone()).err().expect("must refuse");
    assert!(err.to_string().contains("without a token"), "{err}");

    let empty = ServiceConfig {
        token: Some(String::new()),
        ..public.clone()
    };
    assert!(Service::start(empty).is_err(), "an empty token is no token");

    let with_token = ServiceConfig {
        token: Some("s3cret".into()),
        ..public
    };
    let service = Service::start(with_token).unwrap();
    service.stop();
    service.wait().unwrap();
}

#[test]
fn retrying_a_submission_with_an_idempotency_key_creates_one_job() {
    let service = Service::start(config("idem")).unwrap();
    let addr = service.addr();
    let host = format!("Host: {addr}\r\n");
    let job = r#"{"name":"pay invoice 17","program":"true"}"#;
    let keyed = format!("{host}Idempotency-Key: invoice-17\r\n");

    assert_eq!(
        status_of(addr, "POST", "/jobs", &keyed, job),
        "HTTP/1.1 201 Created"
    );
    // The client never saw the answer and sends it again.
    assert_eq!(
        status_of(addr, "POST", "/jobs", &keyed, job),
        "HTTP/1.1 200 OK"
    );
    assert_eq!(
        status_of(addr, "POST", "/jobs", &keyed, job),
        "HTTP/1.1 200 OK"
    );
    assert_eq!(jobs(&service).len(), 1, "one job, not three");

    // Without a key, every POST is a new job.
    assert_eq!(
        status_of(addr, "POST", "/jobs", &host, job),
        "HTTP/1.1 201 Created"
    );
    assert_eq!(
        status_of(addr, "POST", "/jobs", &host, job),
        "HTTP/1.1 201 Created"
    );
    assert_eq!(jobs(&service).len(), 3);

    let too_long = format!("{host}Idempotency-Key: {}\r\n", "k".repeat(201));
    assert_eq!(
        status_of(addr, "POST", "/jobs", &too_long, job),
        "HTTP/1.1 400 Bad Request"
    );
    service.stop();
    service.wait().unwrap();
}

#[test]
fn a_delayed_job_runs_after_its_delay() {
    let service = Service::start(config("delay")).unwrap();
    let addr = service.addr();
    let submitted = Instant::now();
    let (status, body) = post(
        addr,
        "/jobs",
        r#"{"name":"later","program":"true","delay_ms":500}"#,
    )
    .unwrap();
    assert_eq!(status, "HTTP/1.1 201 Created", "{body}");
    let id = serde_json::from_str::<serde_json::Value>(&body).unwrap()["id"]
        .as_i64()
        .unwrap();
    let view = |id: i64| {
        let (_, body) = get(addr, &format!("/jobs/{id}")).unwrap();
        serde_json::from_str::<JobView>(&body).unwrap()
    };
    let first = view(id);
    assert_eq!(first.state, "queued");
    assert!(first.run_after_ms.is_some());

    let deadline = Instant::now() + Duration::from_secs(10);
    while view(id).state != "done" {
        assert!(Instant::now() < deadline, "never ran");
        thread::sleep(Duration::from_millis(10));
    }
    assert!(
        submitted.elapsed() >= Duration::from_millis(500),
        "ran after only {:?}",
        submitted.elapsed()
    );

    let too_long = r#"{"name":"x","program":"true","delay_ms":9999999999}"#;
    assert_eq!(
        post(addr, "/jobs", too_long).unwrap().0,
        "HTTP/1.1 400 Bad Request"
    );
    service.stop();
    service.wait().unwrap();
}

#[test]
fn a_job_submitted_after_another_runs_after_it() {
    let cfg = ServiceConfig {
        workers: 2,
        ..config("deps")
    };
    let service = Service::start(cfg).unwrap();
    let addr = service.addr();
    let log = std::env::temp_dir().join(format!("rae-deps-{}.log", std::process::id()));
    let _ = std::fs::remove_file(&log);
    let id = |body: &str| {
        serde_json::from_str::<serde_json::Value>(body).unwrap()["id"]
            .as_i64()
            .unwrap()
    };
    // a is slow; with two workers b could start at once if it didn't wait.
    let a_body = format!(
        r#"{{"name":"a","program":"sh","args":["-c","sleep 0.3; echo A >> {}"]}}"#,
        log.display()
    );
    let a = id(&post(addr, "/jobs", &a_body).unwrap().1);
    let b_body = format!(
        r#"{{"name":"b","program":"sh","args":["-c","echo B >> {}"],"after":[{a}]}}"#,
        log.display()
    );
    let b = id(&post(addr, "/jobs", &b_body).unwrap().1);

    let all = wait_until_settled(&service);
    assert!(all.iter().all(|j| j.state == "done"), "{all:?}");
    assert_eq!(all.iter().find(|j| j.id == b).unwrap().after, [a]);
    assert_eq!(std::fs::read_to_string(&log).unwrap(), "A\nB\n");
    let _ = std::fs::remove_file(&log);

    for bad in [
        r#"{"name":"x","program":"true","after":[999]}"#.to_string(),
        format!(r#"{{"name":"x","program":"true","after":[{a},{a}]}}"#),
        format!(
            r#"{{"name":"x","program":"true","after":[{}]}}"#,
            (1..=51)
                .map(|i| i.to_string())
                .collect::<Vec<_>>()
                .join(",")
        ),
    ] {
        assert_eq!(
            post(addr, "/jobs", &bad).unwrap().0,
            "HTTP/1.1 400 Bad Request",
            "{bad}"
        );
    }
    service.stop();
    service.wait().unwrap();
}

#[test]
fn a_jobs_output_shows_why_it_failed() {
    let service = Service::start(config("output")).unwrap();
    let addr = service.addr();
    let id = |body: &str| {
        serde_json::from_str::<serde_json::Value>(body).unwrap()["id"]
            .as_i64()
            .unwrap()
    };
    let failing = r#"{"name":"noisy","program":"sh","args":["-c","echo working; echo cannot connect to db >&2; exit 3"]}"#;
    let job = id(&post(addr, "/jobs", failing).unwrap().1);
    let slow = id(&post(
        addr,
        "/jobs",
        r#"{"name":"slow","program":"sleep","args":["30"]}"#,
    )
    .unwrap()
    .1);

    let all = {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let all = jobs(&service);
            if all.iter().any(|j| j.id == job && j.state == "failed") {
                break all;
            }
            assert!(Instant::now() < deadline, "never failed: {all:?}");
            thread::sleep(Duration::from_millis(20));
        }
    };
    assert_eq!(
        all.iter()
            .find(|j| j.id == job)
            .unwrap()
            .last_error
            .as_deref(),
        Some("exited with code 3")
    );

    let (status, body) = get(addr, &format!("/jobs/{job}/output")).unwrap();
    assert_eq!(status, "HTTP/1.1 200 OK", "{body}");
    let output: runtime::JobOutput = serde_json::from_str(&body).unwrap();
    assert_eq!(output.stdout, "working\n");
    assert_eq!(output.stderr, "cannot connect to db\n");
    assert!(output.ran_ms >= 0 && output.max_rss_bytes > 0, "{output:?}");

    assert_eq!(
        get(addr, &format!("/jobs/{slow}/output")).unwrap().0,
        "HTTP/1.1 404 Not Found"
    );
    assert_eq!(
        get(addr, "/jobs/999/output").unwrap().0,
        "HTTP/1.1 404 Not Found"
    );
    assert_eq!(
        get(addr, "/jobs/abc/output").unwrap().0,
        "HTTP/1.1 400 Bad Request"
    );
    runtime::measure::http::request(addr, "DELETE", &format!("/jobs/{slow}"), "").unwrap();
    service.stop();
    service.wait().unwrap();
}

#[test]
fn the_job_list_can_be_filtered_and_paged() {
    let service = Service::start(config("list")).unwrap();
    let addr = service.addr();
    for i in 0..5 {
        let body = format!(r#"{{"name":"job {i}","program":"true","delay_ms":60000}}"#);
        post(addr, "/jobs", &body).unwrap();
    }
    let ids = |path: &str| -> Vec<i64> {
        let (status, body) = get(addr, path).unwrap();
        assert_eq!(status, "HTTP/1.1 200 OK", "{path}: {body}");
        serde_json::from_str::<Vec<JobView>>(&body)
            .unwrap()
            .iter()
            .map(|j| j.id)
            .collect()
    };
    assert_eq!(ids("/jobs"), [1, 2, 3, 4, 5]);
    assert_eq!(ids("/jobs?order=newest&limit=2"), [5, 4]);
    assert_eq!(ids("/jobs?order=newest&limit=2&after=4"), [3, 2]);
    assert_eq!(ids("/jobs?state=queued&limit=1"), [1]);
    assert!(ids("/jobs?state=done").is_empty());

    let (status, counts) = get(addr, "/jobs/counts").unwrap();
    assert_eq!(status, "HTTP/1.1 200 OK");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&counts).unwrap(),
        serde_json::json!({"queued": 5})
    );
    for bad in [
        "/jobs?state=sleeping",
        "/jobs?limit=0",
        "/jobs?limit=5000",
        "/jobs?order=up",
        "/jobs?after=x",
        "/jobs?colour=red",
    ] {
        assert_eq!(
            get(addr, bad).unwrap().0,
            "HTTP/1.1 400 Bad Request",
            "{bad}"
        );
    }
    service.stop();
    service.wait().unwrap();
}

#[test]
fn finished_jobs_are_deleted_after_the_retention_period() {
    let cfg = ServiceConfig {
        retention: Some(Duration::from_millis(100)),
        ..config("retention")
    };
    let service = Service::start(cfg).unwrap();
    let addr = service.addr();
    post(addr, "/jobs", r#"{"name":"quick","program":"true"}"#).unwrap();
    post(
        addr,
        "/jobs",
        r#"{"name":"later","program":"true","delay_ms":600000}"#,
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let names: Vec<String> = jobs(&service).into_iter().map(|j| j.name).collect();
        if names == ["later"] {
            break; // "quick" ran, finished, and was deleted; "later" waits
        }
        assert!(Instant::now() < deadline, "{names:?}");
        thread::sleep(Duration::from_millis(20));
    }
    service.stop();
    service.wait().unwrap();
}

#[test]
fn jobs_can_be_submitted_with_a_priority() {
    let service = Service::start(config("prio")).unwrap();
    let addr = service.addr();
    let body = r#"{"name":"urgent","program":"true","priority":"high","delay_ms":600000}"#;
    assert_eq!(post(addr, "/jobs", body).unwrap().0, "HTTP/1.1 201 Created");
    post(
        addr,
        "/jobs",
        r#"{"name":"plain","program":"true","delay_ms":600000}"#,
    )
    .unwrap();
    let all = jobs(&service);
    assert_eq!(
        all.iter().map(|j| j.priority.as_str()).collect::<Vec<_>>(),
        ["high", "normal"]
    );
    let bad = r#"{"name":"x","program":"true","priority":"urgent"}"#;
    assert_eq!(
        post(addr, "/jobs", bad).unwrap().0,
        "HTTP/1.1 400 Bad Request"
    );
    service.stop();
    service.wait().unwrap();
}

#[test]
fn a_full_queue_refuses_new_jobs_until_there_is_room() {
    let cfg = ServiceConfig {
        max_queued: Some(2),
        ..config("full")
    };
    let service = Service::start(cfg).unwrap();
    let addr = service.addr();
    let host = format!("Host: {addr}\r\n");
    // Delayed jobs stay queued, so the queue fills up and stays full.
    let waiting = r#"{"name":"waits","program":"true","delay_ms":600000}"#;
    for _ in 0..2 {
        assert_eq!(
            post(addr, "/jobs", waiting).unwrap().0,
            "HTTP/1.1 201 Created"
        );
    }
    let answer = raw_request(addr, "POST", "/jobs", &host, waiting);
    assert!(
        answer.starts_with("HTTP/1.1 503 Service Unavailable"),
        "{answer}"
    );
    assert!(answer.contains("Retry-After: 5\r\n"), "{answer}");
    assert!(
        answer.contains("queue full: 2 jobs waiting (limit 2)"),
        "{answer}"
    );
    // A broken job still learns what is wrong with it.
    assert_eq!(
        post(addr, "/jobs", r#"{"name":""}"#).unwrap().0,
        "HTTP/1.1 400 Bad Request"
    );

    // Cancelling one makes room for one.
    let first = jobs(&service)[0].id;
    let (status, _) =
        runtime::measure::http::request(addr, "DELETE", &format!("/jobs/{first}"), "").unwrap();
    assert_eq!(status, "HTTP/1.1 200 OK");
    assert_eq!(
        post(addr, "/jobs", waiting).unwrap().0,
        "HTTP/1.1 201 Created"
    );
    assert_eq!(
        post(addr, "/jobs", waiting).unwrap().0,
        "HTTP/1.1 503 Service Unavailable"
    );
    service.stop();
    service.wait().unwrap();
}

#[test]
fn a_failed_job_can_be_retried_over_http() {
    let service = Service::start(config("retry")).unwrap();
    let addr = service.addr();
    let (_, body) = post(
        addr,
        "/jobs",
        r#"{"name":"flaky","program":"sh","args":["-c","exit 3"]}"#,
    )
    .unwrap();
    let old = serde_json::from_str::<serde_json::Value>(&body).unwrap()["id"]
        .as_i64()
        .unwrap();
    wait_until_settled(&service);

    let (status, body) = post(addr, &format!("/jobs/{old}/retry"), "").unwrap();
    assert_eq!(status, "HTTP/1.1 201 Created", "{body}");
    let created: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(created["retry_of"], old);
    let new = created["id"].as_i64().unwrap();
    assert_ne!(new, old);

    let all = wait_until_settled(&service);
    let job = |id: i64| all.iter().find(|j| j.id == id).unwrap();
    assert_eq!(
        (job(new).name.as_str(), job(new).state.as_str()),
        ("flaky", "failed")
    );
    assert_eq!(job(new).attempts, 2, "a fresh set of attempts, both used");
    assert_eq!(job(old).attempts, 2, "the old job is untouched");

    let (_, body) = post(addr, "/jobs", r#"{"name":"fine","program":"true"}"#).unwrap();
    let fine = serde_json::from_str::<serde_json::Value>(&body).unwrap()["id"]
        .as_i64()
        .unwrap();
    wait_until_settled(&service);
    let (status, body) = post(addr, &format!("/jobs/{fine}/retry"), "").unwrap();
    assert_eq!(status, "HTTP/1.1 409 Conflict");
    assert!(body.contains("is done"), "{body}");
    assert_eq!(
        post(addr, "/jobs/999/retry", "").unwrap().0,
        "HTTP/1.1 404 Not Found"
    );
    // Like POST /jobs: other web sites can't trigger it with a form.
    let host = format!("Host: {addr}\r\n");
    let form = raw_request(
        addr,
        "POST",
        &format!("/jobs/{old}/retry"),
        &format!("{host}Content-Type: text/plain\r\n"),
        "",
    );
    service.stop();
    service.wait().unwrap();
    // raw_request adds its own JSON Content-Type after ours; the server reads
    // the first one it finds, text/plain.
    assert!(form.starts_with("HTTP/1.1 415"), "{form}");
}

#[test]
fn service_wide_job_limits_fill_in_defaults_and_refuse_too_much() {
    use runtime::service::JobLimits;
    let cfg = ServiceConfig {
        job_limits: JobLimits {
            default_timeout: Some(Duration::from_millis(300)),
            max_timeout: Some(Duration::from_secs(5)),
            max_memory: Some(256 << 20),
        },
        max_attempts: 1,
        ..config("limits")
    };
    let service = Service::start(cfg).unwrap();
    let addr = service.addr();
    let (status, body) = post(
        addr,
        "/jobs",
        r#"{"name":"long","program":"true","limits":{"timeout_ms":10000}}"#,
    )
    .unwrap();
    assert_eq!(status, "HTTP/1.1 400 Bad Request");
    assert!(body.contains("timeout_ms must be at most 5000"), "{body}");
    let (status, body) = post(
        addr,
        "/jobs",
        r#"{"name":"big","program":"true","limits":{"memory_bytes":1073741824}}"#,
    )
    .unwrap();
    assert_eq!(status, "HTTP/1.1 400 Bad Request");
    assert!(
        body.contains("memory_bytes must be at most 268435456"),
        "{body}"
    );

    // No timeout asked for: it gets the default and is stopped after 300 ms.
    let start = Instant::now();
    let (status, _) = post(
        addr,
        "/jobs",
        r#"{"name":"forever","program":"sleep","args":["30"]}"#,
    )
    .unwrap();
    assert_eq!(status, "HTTP/1.1 201 Created");
    let all = wait_until_settled(&service);
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "{:?}",
        start.elapsed()
    );
    assert_eq!(
        all[0].last_error.as_deref(),
        Some("timed out, killed by the runtime")
    );
    service.stop();
    service.wait().unwrap();

    // A default longer than the maximum is a configuration mistake.
    let wrong = ServiceConfig {
        job_limits: JobLimits {
            default_timeout: Some(Duration::from_secs(10)),
            max_timeout: Some(Duration::from_secs(5)),
            max_memory: None,
        },
        ..config("limits-wrong")
    };
    assert!(Service::start(wrong).is_err());
}

#[test]
fn jobs_in_a_group_take_turns() {
    let cfg = ServiceConfig {
        groups: [("gpu".to_string(), 1)].into(),
        workers: 3,
        ..config("groups")
    };
    let service = Service::start(cfg).unwrap();
    let addr = service.addr();
    let (status, body) = post(
        addr,
        "/jobs",
        r#"{"name":"x","program":"true","group":"gpus"}"#,
    )
    .unwrap();
    assert_eq!(status, "HTTP/1.1 400 Bad Request");
    assert!(
        body.contains("unknown group \"gpus\"; this raed has: gpu"),
        "{body}"
    );

    let job = r#"{"name":"train","program":"sleep","args":["0.3"],"group":"gpu"}"#;
    for _ in 0..3 {
        assert_eq!(post(addr, "/jobs", job).unwrap().0, "HTTP/1.1 201 Created");
    }
    // 3 free workers, but never more than one "gpu" job running.
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut most = 0;
    loop {
        let all = jobs(&service);
        assert!(all.iter().all(|j| j.group.as_deref() == Some("gpu")));
        most = most.max(all.iter().filter(|j| j.state == "running").count());
        if all.iter().all(|j| j.state == "done") {
            break;
        }
        assert!(Instant::now() < deadline, "{all:?}");
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(most, 1);
    service.stop();
    service.wait().unwrap();
}

#[test]
fn a_retry_sent_twice_with_an_idempotency_key_creates_one_job() {
    let service = Service::start(config("retry-key")).unwrap();
    let addr = service.addr();
    let (_, body) = post(addr, "/jobs", r#"{"name":"flaky","program":"false"}"#).unwrap();
    let old = serde_json::from_str::<serde_json::Value>(&body).unwrap()["id"]
        .as_i64()
        .unwrap();
    wait_until_settled(&service);
    let headers = format!("Host: {addr}\r\nIdempotency-Key: retry-{old}\r\n");
    let path = format!("/jobs/{old}/retry");
    let first = raw_request(addr, "POST", &path, &headers, "{}");
    let again = raw_request(addr, "POST", &path, &headers, "{}");
    assert!(first.starts_with("HTTP/1.1 201 Created"), "{first}");
    assert!(again.starts_with("HTTP/1.1 200 OK"), "{again}");
    let id = |answer: &str| {
        let body = answer.split_once("\r\n\r\n").unwrap().1;
        serde_json::from_str::<serde_json::Value>(body).unwrap()["id"]
            .as_i64()
            .unwrap()
    };
    assert_eq!(id(&first), id(&again), "the same job both times");
    service.stop();
    service.wait().unwrap();
}

#[test]
fn an_idle_raed_starts_a_new_job_at_once() {
    // Idle, the runner looks for work less and less often (up to every
    // 320 ms); a job submitted here wakes it instead of waiting for that.
    let service = Service::start(config("wake")).unwrap();
    let addr = service.addr();
    let mut slowest = Duration::ZERO;
    // After a job, the runner looks again at 20, 60, 140, 300, 620, 940 and
    // 1260 ms. Submitting at 700 and 1000 ms lands 240 and 260 ms before its
    // next look: without the wake-up those jobs would wait that long.
    for pause in [700, 1000] {
        thread::sleep(Duration::from_millis(pause));
        let start = Instant::now();
        let (_, body) = post(addr, "/jobs", r#"{"name":"quick","program":"true"}"#).unwrap();
        let id = serde_json::from_str::<serde_json::Value>(&body).unwrap()["id"]
            .as_i64()
            .unwrap();
        loop {
            let (_, job) = get(addr, &format!("/jobs/{id}")).unwrap();
            if serde_json::from_str::<JobView>(&job).unwrap().state == "done" {
                break;
            }
            assert!(start.elapsed() < Duration::from_secs(5));
            thread::sleep(Duration::from_millis(2));
        }
        slowest = slowest.max(start.elapsed());
    }
    assert!(slowest < Duration::from_millis(150), "slowest: {slowest:?}");
    service.stop();
    service.wait().unwrap();
}

#[test]
fn a_schedule_queues_one_job_per_interval_until_deleted() {
    use runtime::service::ScheduleView;
    let service = Service::start(config("schedules")).unwrap();
    let addr = service.addr();
    for (bad, why) in [
        (
            r#"{"every_secs":0,"job":{"name":"x","program":"true"}}"#,
            "every_secs",
        ),
        (
            r#"{"every_secs":1,"job":{"name":"x","program":"true","after":[1]}}"#,
            "delay_ms or after",
        ),
        (
            r#"{"every_secs":1,"job":{"name":"x","program":"true","group":"gpu"}}"#,
            "unknown group",
        ),
        (
            r#"{"every_secs":1,"job":{"name":"","program":"true"}}"#,
            "must not be empty",
        ),
    ] {
        let (status, body) = post(addr, "/schedules", bad).unwrap();
        assert_eq!(status, "HTTP/1.1 400 Bad Request", "{bad}");
        assert!(body.contains(why), "{body}");
    }

    let start = Instant::now();
    let (status, body) = post(
        addr,
        "/schedules",
        r#"{"every_secs":1,"job":{"name":"tick","program":"true"}}"#,
    )
    .unwrap();
    assert_eq!(status, "HTTP/1.1 201 Created", "{body}");
    let created: ScheduleView = serde_json::from_str(&body).unwrap();
    assert_eq!((created.name.as_str(), created.every_secs), ("tick", 1));

    thread::sleep(Duration::from_millis(2_600));
    let (_, list) = get(addr, "/schedules").unwrap();
    let list: Vec<ScheduleView> = serde_json::from_str(&list).unwrap();
    assert_eq!(list.len(), 1);
    assert!(list[0].last_run_ms.is_some());
    let (status, _) =
        runtime::measure::http::request(addr, "DELETE", &format!("/schedules/{}", created.id), "")
            .unwrap();
    assert_eq!(status, "HTTP/1.1 200 OK");
    let elapsed = start.elapsed().as_secs_f64();

    // Due at 0, 1, 2 s: one job each, never two for the same second.
    let ticks = jobs(&service)
        .into_iter()
        .filter(|j| j.name == "tick")
        .count();
    assert!(
        (2..=elapsed.floor() as usize + 1).contains(&ticks),
        "{ticks} jobs in {elapsed:.1} s"
    );
    thread::sleep(Duration::from_millis(1_500));
    let after_delete = jobs(&service)
        .into_iter()
        .filter(|j| j.name == "tick")
        .count();
    assert_eq!(
        after_delete, ticks,
        "a deleted schedule queues nothing more"
    );
    assert_eq!(
        runtime::measure::http::request(addr, "DELETE", &format!("/schedules/{}", created.id), "")
            .unwrap()
            .0,
        "HTTP/1.1 404 Not Found"
    );
    service.stop();
    service.wait().unwrap();
}

#[test]
fn the_token_protects_schedules_too() {
    let cfg = ServiceConfig {
        token: Some("secret-123".into()),
        ..config("schedules-token")
    };
    let service = Service::start(cfg).unwrap();
    let addr = service.addr();
    let body = r#"{"every_secs":60,"job":{"name":"x","program":"true"}}"#;
    assert_eq!(
        post(addr, "/schedules", body).unwrap().0,
        "HTTP/1.1 401 Unauthorized"
    );
    assert_eq!(
        get(addr, "/schedules").unwrap().0,
        "HTTP/1.1 401 Unauthorized"
    );
    service.stop();
    service.wait().unwrap();
}

#[test]
fn two_raeds_on_one_queue_queue_each_scheduled_run_once() {
    let url = database_url();
    let schema = format!("sched_{}", std::process::id());
    let pg = || ServiceConfig {
        listen: "127.0.0.1:0".into(),
        backend: Backend::Postgres {
            url: url.clone(),
            schema: schema.clone(),
            lease: Duration::from_secs(30),
        },
        ..config("schedules-pg")
    };
    let a = match Service::start(pg()) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("skipped: no PostgreSQL ({e}); start it with ./scripts/postgres.sh up");
            return;
        }
    };
    let b = Service::start(pg()).unwrap();
    let start = Instant::now();
    let (status, _) = post(
        a.addr(),
        "/schedules",
        r#"{"every_secs":1,"job":{"name":"tick","program":"true"}}"#,
    )
    .unwrap();
    assert_eq!(status, "HTTP/1.1 201 Created");
    thread::sleep(Duration::from_millis(3_500));
    a.stop();
    b.stop();
    let elapsed = start.elapsed().as_secs_f64();
    let ticks = jobs(&a).into_iter().filter(|j| j.name == "tick").count();
    a.wait().unwrap();
    b.wait().unwrap();
    if let Ok(mut c) = postgres::Client::connect(&url, postgres::NoTls) {
        let _ = c.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"));
    }
    // Both raeds look every second; without the key each run would be
    // queued twice (about 8 jobs).
    assert!(
        (3..=elapsed.floor() as usize + 1).contains(&ticks),
        "{ticks} jobs in {elapsed:.1} s"
    );
}

/// Most jobs seen running at once while 5 jobs holding 60 MiB each for
/// 0.4 s run under resource-aware admission with `budget_mib` of memory.
fn most_running_with_memory_budget(budget_mib: u64) -> usize {
    use runtime::exec::admission::Budget;
    let cfg = ServiceConfig {
        workers: 4,
        admission: Some(Budget {
            cores: 8.0,
            memory: budget_mib << 20,
        }),
        ..config(&format!("aware-{budget_mib}"))
    };
    let service = Service::start(cfg).unwrap();
    let addr = service.addr();
    let job = serde_json::json!({
        "name": "holds 60 MiB",
        "program": env!("CARGO_BIN_EXE_hog"),
        "args": ["--mem", "60", "--sleep-ms", "400"],
    })
    .to_string();
    for _ in 0..5 {
        assert_eq!(post(addr, "/jobs", &job).unwrap().0, "HTTP/1.1 201 Created");
    }
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut most = 0;
    loop {
        let all = jobs(&service);
        most = most.max(all.iter().filter(|j| j.state == "running").count());
        if all.iter().all(|j| j.state == "done") {
            break;
        }
        assert!(Instant::now() < deadline, "{all:?}");
        thread::sleep(Duration::from_millis(10));
    }
    service.stop();
    service.wait().unwrap();
    most
}

#[test]
fn resource_aware_admission_runs_only_what_fits_in_memory() {
    // The first run of a never-seen name runs alone and is measured
    // (~60 MiB). Then: two don't fit in 100 MiB, four fit in 1000 MiB.
    assert_eq!(most_running_with_memory_budget(100), 1);
    assert!(most_running_with_memory_budget(1000) >= 2);
}

#[test]
fn a_job_queued_by_another_raed_wakes_an_idle_one_at_once() {
    use runtime::{JobQueue, PgQueue, ProcessSpec};
    let url = database_url();
    let schema = format!("notify_{}", std::process::id());
    let cfg = ServiceConfig {
        backend: Backend::Postgres {
            url: url.clone(),
            schema: schema.clone(),
            lease: Duration::from_secs(30),
        },
        ..config("notify")
    };
    let service = match Service::start(cfg) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("skipped: no PostgreSQL ({e}); start it with ./scripts/postgres.sh up");
            return;
        }
    };
    let addr = service.addr();
    // Another raed's queue handle: its jobs can't wake this raed in-process.
    let elsewhere = PgQueue::connect(&url, &schema, Duration::from_secs(30), 2).unwrap();
    let mut slowest = Duration::ZERO;
    // After 700 and 1000 ms idle, the runner's next look is 240 and 260 ms
    // away (see an_idle_raed_starts_a_new_job_at_once).
    for pause in [700, 1000] {
        thread::sleep(Duration::from_millis(pause));
        let start = Instant::now();
        let id = elsewhere
            .enqueue("from elsewhere", &ProcessSpec::new("true"))
            .unwrap();
        loop {
            let (_, job) = get(addr, &format!("/jobs/{id}")).unwrap();
            if serde_json::from_str::<JobView>(&job).unwrap().state == "done" {
                break;
            }
            assert!(start.elapsed() < Duration::from_secs(5));
            thread::sleep(Duration::from_millis(2));
        }
        slowest = slowest.max(start.elapsed());
    }
    service.stop();
    service.wait().unwrap();
    if let Ok(mut c) = postgres::Client::connect(&url, postgres::NoTls) {
        let _ = c.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"));
    }
    assert!(slowest < Duration::from_millis(150), "slowest: {slowest:?}");
}
