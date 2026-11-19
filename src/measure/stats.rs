use std::fmt;
use std::time::Duration;

use crate::exec::job::{JobReport, Outcome};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Percentiles {
    pub p50: Duration,
    pub p95: Duration,
    pub p99: Duration,
    pub max: Duration,
}

impl Percentiles {
    /// `None` when there are no values.
    pub fn of(mut values: Vec<Duration>) -> Option<Self> {
        if values.is_empty() {
            return None;
        }
        values.sort_unstable();
        Some(Percentiles {
            p50: nearest_rank(&values, 50.0),
            p95: nearest_rank(&values, 95.0),
            p99: nearest_rank(&values, 99.0),
            max: *values.last().unwrap(),
        })
    }
}

/// Nearest-rank percentile: the smallest value that at least `p`% of the
/// values are less than or equal to. `sorted` must be sorted and non-empty.
pub fn nearest_rank(sorted: &[Duration], p: f64) -> Duration {
    let rank = (p / 100.0 * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

/// Totals and latency percentiles for one run of the pool.
#[derive(Debug, Clone)]
pub struct Summary {
    pub jobs: usize,
    pub completed: usize,
    /// Jobs that panicked or, for process jobs, failed.
    pub failed: usize,
    pub wall: Duration,
    /// Jobs finished per second of wall time.
    pub throughput: f64,
    pub waited: Option<Percentiles>,
    pub ran: Option<Percentiles>,
    pub cpu: Option<Percentiles>,
    /// CPU time of all jobs added together.
    pub cpu_total: Duration,
    /// Bytes allocated by all jobs added together.
    pub allocated_total: u64,
    /// The largest peak of any single job.
    pub peak_max: u64,
}

impl Summary {
    pub fn new(reports: &[JobReport], wall: Duration) -> Self {
        let completed = reports
            .iter()
            .filter(|r| r.outcome == Outcome::Completed)
            .count();
        let secs = wall.as_secs_f64();
        Summary {
            jobs: reports.len(),
            completed,
            failed: reports.len() - completed,
            wall,
            throughput: if secs > 0.0 {
                reports.len() as f64 / secs
            } else {
                0.0
            },
            waited: Percentiles::of(reports.iter().map(|r| r.waited).collect()),
            ran: Percentiles::of(reports.iter().map(|r| r.ran).collect()),
            cpu: Percentiles::of(reports.iter().map(|r| r.usage.cpu).collect()),
            cpu_total: reports.iter().map(|r| r.usage.cpu).sum(),
            allocated_total: reports.iter().map(|r| r.usage.allocated).sum(),
            peak_max: reports.iter().map(|r| r.usage.peak).max().unwrap_or(0),
        }
    }
}

/// Human-readable byte count: 512 B, 1.5 KiB, 40.0 MiB.
pub fn fmt_bytes(bytes: u64) -> String {
    const UNITS: [&str; 4] = ["B", "KiB", "MiB", "GiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

impl fmt::Display for Summary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "jobs        {} ({} ok, {} failed)",
            self.jobs, self.completed, self.failed
        )?;
        writeln!(f, "wall time   {:.2?}", self.wall)?;
        writeln!(f, "throughput  {:.1} jobs/s", self.throughput)?;
        writeln!(
            f,
            "{:<10} {:>9} {:>9} {:>9} {:>9}",
            "", "p50", "p95", "p99", "max"
        )?;
        for (label, p) in [
            ("waited", self.waited),
            ("ran", self.ran),
            ("cpu", self.cpu),
        ] {
            match p {
                Some(p) => writeln!(
                    f,
                    "{:<10} {:>9.1?} {:>9.1?} {:>9.1?} {:>9.1?}",
                    label, p.p50, p.p95, p.p99, p.max
                )?,
                None => writeln!(f, "{label:<10} no jobs")?,
            }
        }
        writeln!(f, "cpu total   {:.2?}", self.cpu_total)?;
        writeln!(
            f,
            "memory      {} allocated in total, largest job peak {}",
            fmt_bytes(self.allocated_total),
            fmt_bytes(self.peak_max)
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(values: &[u64]) -> Vec<Duration> {
        values.iter().map(|&v| Duration::from_millis(v)).collect()
    }

    #[test]
    fn nearest_rank_on_1_to_100() {
        let sorted = ms(&(1..=100).collect::<Vec<_>>());
        assert_eq!(nearest_rank(&sorted, 50.0), Duration::from_millis(50));
        assert_eq!(nearest_rank(&sorted, 95.0), Duration::from_millis(95));
        assert_eq!(nearest_rank(&sorted, 99.0), Duration::from_millis(99));
        assert_eq!(nearest_rank(&sorted, 100.0), Duration::from_millis(100));
    }

    #[test]
    fn one_slow_value_shows_in_the_tail_not_the_median() {
        let mut values = ms(&[10; 99]);
        values.push(Duration::from_millis(1000));
        let p = Percentiles::of(values).unwrap();
        assert_eq!(p.p50, Duration::from_millis(10));
        assert_eq!(p.p99, Duration::from_millis(10));
        assert_eq!(p.max, Duration::from_millis(1000));
    }

    #[test]
    fn unsorted_input_is_sorted_first() {
        let p = Percentiles::of(ms(&[30, 10, 20])).unwrap();
        assert_eq!(p.p50, Duration::from_millis(20));
        assert_eq!(p.max, Duration::from_millis(30));
    }

    #[test]
    fn bytes_are_formatted_with_binary_units() {
        assert_eq!(fmt_bytes(512), "512 B");
        assert_eq!(fmt_bytes(1536), "1.5 KiB");
        assert_eq!(fmt_bytes(40 << 20), "40.0 MiB");
    }

    #[test]
    fn empty_input_has_no_percentiles() {
        assert_eq!(Percentiles::of(Vec::new()), None);
    }
}
