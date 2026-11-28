//! A job must not outlive the raed that started it: an orphan would keep
//! running while another raed runs the job again (found by
//! examples/chaos.rs: a group of 2 with 4 copies alive).

use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use runtime::measure::http::{get, post};

/// Live processes whose command line contains `marker`.
fn alive_with(marker: &str) -> usize {
    std::fs::read_dir("/proc")
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| {
            e.file_name()
                .to_string_lossy()
                .bytes()
                .all(|b| b.is_ascii_digit())
        })
        .filter_map(|e| std::fs::read(e.path().join("cmdline")).ok())
        .filter(|cmd| cmd.split(|&b| b == 0).any(|a| a == marker.as_bytes()))
        .count()
}

#[test]
fn a_job_dies_with_the_raed_that_started_it() {
    let dir = std::env::temp_dir().join(format!("rae-orphan-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let port = 7600 + (std::process::id() % 100) as u16;
    let addr = format!("127.0.0.1:{port}");
    let mut raed = Command::new(env!("CARGO_BIN_EXE_raed"))
        .args(["--listen", &addr, "--data", dir.to_str().unwrap()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let addr = addr.parse().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while get(addr, "/health").is_err() {
        assert!(Instant::now() < deadline, "raed didn't start");
        thread::sleep(Duration::from_millis(20));
    }

    // A long job, findable by a marker in its command line.
    let marker = format!("orphan-marker-{}", std::process::id());
    let job = serde_json::json!({
        "name": "long",
        "program": env!("CARGO_BIN_EXE_hog"),
        "args": ["--sleep-ms", "30000", "--tag", marker],
    });
    assert!(
        post(addr, "/jobs", &job.to_string())
            .unwrap()
            .0
            .contains("201")
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while alive_with(&marker) == 0 {
        assert!(Instant::now() < deadline, "the job never started");
        thread::sleep(Duration::from_millis(20));
    }

    raed.kill().unwrap(); // SIGKILL: no graceful shutdown, no cleanup code
    raed.wait().unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while alive_with(&marker) > 0 {
        assert!(
            Instant::now() < deadline,
            "the job outlived its raed: it would run on as an orphan"
        );
        thread::sleep(Duration::from_millis(20));
    }
    let _ = std::fs::remove_dir_all(&dir);
}
