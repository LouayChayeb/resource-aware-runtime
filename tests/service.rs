use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

use runtime::measure::http::{get, post};
use runtime::service::{JobView, Service, ServiceConfig};
use runtime::{HistoryStore, SqliteStore};

fn config(name: &str) -> ServiceConfig {
    let dir: PathBuf =
        std::env::temp_dir().join(format!("rae-service-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    ServiceConfig {
        listen: "127.0.0.1:0".into(),
        queue_path: dir.join("queue.db"),
        history_path: dir.join("history.db"),
        workers: 2,
        max_attempts: 2,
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

    service.stop();
    let stats = service.wait().unwrap();
    assert_eq!((stats.succeeded, stats.failed_attempts), (5, 2));

    // Every attempt is in the history database.
    let history = SqliteStore::open(&cfg.history_path).unwrap();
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
