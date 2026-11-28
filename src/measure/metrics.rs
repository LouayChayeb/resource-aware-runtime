//! Live counters for a running pool, rendered in the Prometheus text format.
//!
//! Three kinds of metric:
//! - counter: only goes up (jobs finished so far). Graphs use its rate.
//! - gauge: goes up and down (jobs running right now).
//! - histogram: counts observations per bucket ("waited at most 10 ms"), so
//!   Prometheus can estimate percentiles across many scrapes.
//!
//! Workers update atomics; nothing here takes a lock. Gauges that live in
//! the pool's locked state (queue length, reserved memory) are passed in when
//! rendering.

use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Bucket upper bounds in seconds, from 1 ms to 10 s.
pub const BUCKETS: [f64; 12] = [
    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

pub struct Histogram {
    /// Observations per bucket (not cumulative); the last slot is "+Inf".
    counts: [AtomicU64; BUCKETS.len() + 1],
    sum_micros: AtomicU64,
}

impl Default for Histogram {
    fn default() -> Self {
        Histogram {
            counts: std::array::from_fn(|_| AtomicU64::new(0)),
            sum_micros: AtomicU64::new(0),
        }
    }
}

impl Histogram {
    pub fn observe(&self, d: Duration) {
        let secs = d.as_secs_f64();
        let bucket = BUCKETS
            .iter()
            .position(|&b| secs <= b)
            .unwrap_or(BUCKETS.len());
        self.counts[bucket].fetch_add(1, Ordering::Relaxed);
        self.sum_micros
            .fetch_add(d.as_micros() as u64, Ordering::Relaxed);
    }

    pub fn count(&self) -> u64 {
        self.counts.iter().map(|c| c.load(Ordering::Relaxed)).sum()
    }

    /// Prometheus wants cumulative buckets: `le="0.01"` counts everything
    /// at or below 10 ms, so the "+Inf" bucket equals the total count.
    fn render(&self, out: &mut String, name: &str, help: &str) {
        let _ = writeln!(out, "# HELP {name} {help}");
        let _ = writeln!(out, "# TYPE {name} histogram");
        let mut cumulative = 0;
        for (i, count) in self.counts.iter().enumerate() {
            cumulative += count.load(Ordering::Relaxed);
            let le = BUCKETS.get(i).map_or("+Inf".to_string(), |b| b.to_string());
            let _ = writeln!(out, "{name}_bucket{{le=\"{le}\"}} {cumulative}");
        }
        let sum = self.sum_micros.load(Ordering::Relaxed) as f64 / 1e6;
        let _ = writeln!(out, "{name}_sum {sum}");
        let _ = writeln!(out, "{name}_count {cumulative}");
    }
}

/// Requests an HTTP API answered, by method, route and status, and how long
/// they took. Routes are templates (`/jobs/{id}`), never raw paths: every
/// distinct label set is a separate series in Prometheus, so raw ids would
/// grow without end.
#[derive(Default)]
pub struct HttpMetrics {
    requests: Mutex<BTreeMap<(&'static str, &'static str, u16), u64>>,
    duration: Histogram,
}

impl HttpMetrics {
    pub fn observe(&self, method: &str, route: &'static str, status: u16, took: Duration) {
        let method = match method {
            "GET" => "GET",
            "POST" => "POST",
            "DELETE" => "DELETE",
            _ => "other",
        };
        *self
            .requests
            .lock()
            .unwrap()
            .entry((method, route, status))
            .or_insert(0) += 1;
        self.duration.observe(took);
    }

    /// How many requests matched, for tests.
    pub fn count(&self, method: &str, route: &str, status: u16) -> u64 {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|((m, r, s), _)| *m == method && *r == route && *s == status)
            .map(|(_, n)| n)
            .sum()
    }

    pub fn render(&self, out: &mut String, prefix: &str) {
        let name = format!("{prefix}_http_requests_total");
        let _ = writeln!(
            out,
            "# HELP {name} HTTP requests answered, by method, route and status."
        );
        let _ = writeln!(out, "# TYPE {name} counter");
        for ((method, route, status), n) in self.requests.lock().unwrap().iter() {
            let _ = writeln!(
                out,
                "{name}{{method=\"{method}\",route=\"{route}\",status=\"{status}\"}} {n}"
            );
        }
        self.duration.render(
            out,
            &format!("{prefix}_http_request_seconds"),
            "Time from a request read to its answer computed.",
        );
    }
}

/// Everything a pool counts while it runs.
#[derive(Default)]
pub struct Metrics {
    pub submitted: AtomicU64,
    pub rejected_queue_full: AtomicU64,
    pub rejected_too_large: AtomicU64,
    pub completed: AtomicU64,
    pub panicked: AtomicU64,
    pub failed: AtomicU64,
    pub cancelled: AtomicU64,
    pub running: AtomicU64,
    pub cpu_micros: AtomicU64,
    pub allocated_bytes: AtomicU64,
    pub wait: Histogram,
    pub run: Histogram,
}

/// Values read from the pool's state at render time.
#[derive(Debug, Clone, Copy)]
pub struct Gauges {
    pub workers: usize,
    pub queued: usize,
    pub reserved_bytes: u64,
    pub budget_bytes: u64,
}

fn metric(out: &mut String, kind: &str, name: &str, help: &str, value: impl std::fmt::Display) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} {kind}");
    let _ = writeln!(out, "{name} {value}");
}

fn labelled(
    out: &mut String,
    kind: &str,
    name: &str,
    help: &str,
    label: &str,
    values: &[(&str, u64)],
) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} {kind}");
    for (value_label, value) in values {
        let _ = writeln!(out, "{name}{{{label}=\"{value_label}\"}} {value}");
    }
}

impl Metrics {
    pub fn render(&self, gauges: Gauges) -> String {
        let get = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let mut out = String::new();

        metric(
            &mut out,
            "counter",
            "runtime_jobs_submitted_total",
            "Jobs accepted into the queue.",
            get(&self.submitted),
        );
        labelled(
            &mut out,
            "counter",
            "runtime_jobs_rejected_total",
            "Jobs refused at submit.",
            "reason",
            &[
                ("queue_full", get(&self.rejected_queue_full)),
                ("too_large", get(&self.rejected_too_large)),
            ],
        );
        labelled(
            &mut out,
            "counter",
            "runtime_jobs_finished_total",
            "Jobs that ran to the end, by outcome.",
            "outcome",
            &[
                ("completed", get(&self.completed)),
                ("panicked", get(&self.panicked)),
                ("failed", get(&self.failed)),
                ("cancelled", get(&self.cancelled)),
            ],
        );
        metric(
            &mut out,
            "gauge",
            "runtime_jobs_running",
            "Jobs running right now.",
            get(&self.running),
        );
        metric(
            &mut out,
            "gauge",
            "runtime_jobs_queued",
            "Jobs waiting in the queue.",
            gauges.queued,
        );
        metric(
            &mut out,
            "gauge",
            "runtime_workers",
            "Worker threads.",
            gauges.workers,
        );
        metric(
            &mut out,
            "gauge",
            "runtime_memory_reserved_bytes",
            "Memory reserved by running jobs.",
            gauges.reserved_bytes,
        );
        if gauges.budget_bytes != u64::MAX {
            metric(
                &mut out,
                "gauge",
                "runtime_memory_budget_bytes",
                "Memory running jobs may reserve in total.",
                gauges.budget_bytes,
            );
        }
        metric(
            &mut out,
            "counter",
            "runtime_job_cpu_seconds_total",
            "CPU time used by jobs (the child's CPU time for process jobs).",
            get(&self.cpu_micros) as f64 / 1e6,
        );
        metric(
            &mut out,
            "counter",
            "runtime_job_allocated_bytes_total",
            "Heap bytes allocated by thread jobs.",
            get(&self.allocated_bytes),
        );
        self.wait.render(
            &mut out,
            "runtime_job_wait_seconds",
            "Time from submit to start.",
        );
        self.run.render(
            &mut out,
            "runtime_job_run_seconds",
            "Time from start to finish.",
        );
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn observations_land_in_the_first_bucket_that_fits() {
        let h = Histogram::default();
        h.observe(Duration::from_micros(500)); // <= 1 ms
        h.observe(Duration::from_millis(1)); //   <= 1 ms (bounds are inclusive)
        h.observe(Duration::from_millis(30)); //  <= 50 ms
        h.observe(Duration::from_secs(60)); //    +Inf
        let mut out = String::new();
        h.render(&mut out, "t", "test");
        assert!(out.contains("t_bucket{le=\"0.001\"} 2\n"));
        assert!(out.contains("t_bucket{le=\"0.025\"} 2\n"));
        assert!(out.contains("t_bucket{le=\"0.05\"} 3\n"));
        assert!(out.contains("t_bucket{le=\"10\"} 3\n"));
        assert!(out.contains("t_bucket{le=\"+Inf\"} 4\n"));
        assert!(out.contains("t_count 4\n"));
        assert!(out.contains("t_sum 60.0315\n"));
    }

    #[test]
    fn an_unlimited_budget_is_left_out() {
        let gauges = Gauges {
            workers: 1,
            queued: 0,
            reserved_bytes: 0,
            budget_bytes: u64::MAX,
        };
        let text = Metrics::default().render(gauges);
        assert!(!text.contains("runtime_memory_budget_bytes"));
        assert!(text.contains("runtime_workers 1\n"));
    }
}
