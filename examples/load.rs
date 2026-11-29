//! Load test: many clients submitting jobs to one raed at once.
//!
//!   cargo run --release --example load -- ADDR [CLIENTS] [JOBS_EACH] [delayed|run]
//!
//! `delayed` (default): jobs start in an hour, so this measures the API and
//! the database write alone. `run`: jobs are `true`, and the time until all
//! are done is reported too. Prints submit latency percentiles, throughput,
//! and one JSON line. scripts/load.sh starts a raed (and perf) around it.

use std::net::SocketAddr;
use std::thread;
use std::time::{Duration, Instant};

use runtime::measure::http::{get, post};

fn percentile(sorted: &[Duration], p: f64) -> Duration {
    let rank = ((p * sorted.len() as f64).ceil() as usize).clamp(1, sorted.len());
    sorted[rank - 1]
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let addr: SocketAddr = args
        .first()
        .map_or("127.0.0.1:7878", String::as_str)
        .parse()
        .expect("address");
    let clients: usize = args.get(1).map_or(8, |s| s.parse().expect("CLIENTS"));
    let each: usize = args.get(2).map_or(250, |s| s.parse().expect("JOBS_EACH"));
    let run = args.get(3).is_some_and(|m| m == "run");
    let body = if run {
        r#"{"name":"load","program":"true"}"#
    } else {
        r#"{"name":"load","program":"true","delay_ms":3600000}"#
    };

    let start = Instant::now();
    let handles: Vec<_> = (0..clients)
        .map(|_| {
            thread::spawn(move || {
                let mut took = Vec::with_capacity(each);
                let mut refused = 0;
                for _ in 0..each {
                    let t = Instant::now();
                    let (status, _) = post(addr, "/jobs", body).expect("raed reachable");
                    took.push(t.elapsed());
                    if !status.contains("201") {
                        refused += 1;
                    }
                }
                (took, refused)
            })
        })
        .collect();
    let mut all = Vec::new();
    let mut refused = 0;
    for h in handles {
        let (took, r) = h.join().unwrap();
        all.extend(took);
        refused += r;
    }
    let submit_secs = start.elapsed().as_secs_f64();
    all.sort();
    let total = all.len();

    // With `run`: wait until every job has ended.
    let done_secs = run.then(|| {
        loop {
            let (_, counts) = get(addr, "/jobs/counts").expect("raed reachable");
            let counts: serde_json::Value = serde_json::from_str(&counts).unwrap();
            let busy = ["queued", "running"]
                .iter()
                .map(|s| counts[s].as_u64().unwrap_or(0))
                .sum::<u64>();
            if busy == 0 {
                break start.elapsed().as_secs_f64();
            }
            thread::sleep(Duration::from_millis(50));
        }
    });

    let ms = |d: Duration| d.as_secs_f64() * 1000.0;
    let (p50, p95, p99, max) = (
        ms(percentile(&all, 0.50)),
        ms(percentile(&all, 0.95)),
        ms(percentile(&all, 0.99)),
        ms(*all.last().unwrap()),
    );
    println!(
        "{total} submits from {clients} clients in {submit_secs:.2} s: {:.0} jobs/s, {refused} refused",
        total as f64 / submit_secs
    );
    println!("submit latency: P50 {p50:.2} ms, P95 {p95:.2} ms, P99 {p99:.2} ms, max {max:.1} ms");
    if let Some(done) = done_secs {
        println!(
            "all {total} jobs done after {done:.2} s: {:.0} jobs/s end to end",
            total as f64 / done
        );
    }
    println!(
        "{}",
        serde_json::json!({
            "submits": total, "clients": clients, "submit_per_s": (total as f64 / submit_secs).round(),
            "p50_ms": (p50 * 100.0).round() / 100.0, "p95_ms": (p95 * 100.0).round() / 100.0,
            "p99_ms": (p99 * 100.0).round() / 100.0, "max_ms": (max * 10.0).round() / 10.0,
            "refused": refused, "done_s": done_secs.map(|d| (d * 100.0).round() / 100.0),
        })
    );
}
