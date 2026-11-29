//! Resource-aware admission: start a job only if what it is expected to
//! need fits in what is free, instead of "N workers, N jobs".
//!
//! Three parts:
//!
//! - [`Estimator`] predicts a job's needs from its own past runs, by name.
//!   CPU uses a high percentile: guessing too low only makes jobs slower.
//!   Memory uses the maximum seen: guessing too low gets a job killed.
//! - [`Budget`] is what the machine (or the cgroup raed runs in) has.
//! - [`Admission`] decides, job by job in queue order, whether each fits
//!   in what is free, never lets a big job starve behind small ones, and
//!   lets only one job of a never-seen name run until it has been measured.

use std::collections::{HashMap, VecDeque};
use std::time::Duration;

/// What a job uses (or is expected to use).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Needs {
    /// CPU cores, e.g. 2.0 for a job keeping two cores busy.
    pub cores: f64,
    /// Peak resident memory in bytes.
    pub memory: u64,
}

impl Needs {
    pub const ZERO: Needs = Needs {
        cores: 0.0,
        memory: 0,
    };

    /// What a finished run used: CPU time over wall time, and its peak.
    pub fn measured(cpu: Duration, wall: Duration, peak_memory: u64) -> Needs {
        let wall = wall.as_secs_f64();
        Needs {
            cores: if wall > 0.0 {
                cpu.as_secs_f64() / wall
            } else {
                0.0
            },
            memory: peak_memory,
        }
    }
}

/// Predicts a job's needs from the last `window` runs of jobs with the same
/// name.
#[derive(Debug)]
pub struct Estimator {
    window: usize,
    runs: HashMap<String, VecDeque<Needs>>,
}

/// The percentile of past CPU use taken as the prediction.
const CPU_PERCENTILE: f64 = 0.95;

impl Estimator {
    pub fn new(window: usize) -> Estimator {
        Estimator {
            window: window.max(1),
            runs: HashMap::new(),
        }
    }

    /// Records what a finished run of `name` used.
    pub fn observe(&mut self, name: &str, used: Needs) {
        let runs = self.runs.entry(name.to_string()).or_default();
        if runs.len() == self.window {
            runs.pop_front();
        }
        runs.push_back(used);
    }

    /// Expected needs of the next run of `name`; `None` if no run of it has
    /// been seen.
    pub fn predict(&self, name: &str) -> Option<Needs> {
        let runs = self.runs.get(name).filter(|r| !r.is_empty())?;
        let mut cores: Vec<f64> = runs.iter().map(|n| n.cores).collect();
        cores.sort_by(f64::total_cmp);
        // Nearest rank: the smallest value at or above 95 % of the runs.
        let rank = ((CPU_PERCENTILE * cores.len() as f64).ceil() as usize).clamp(1, cores.len());
        Some(Needs {
            cores: cores[rank - 1],
            memory: runs.iter().map(|n| n.memory).max().unwrap_or(0),
        })
    }
}

/// What the machine has for jobs.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Budget {
    pub cores: f64,
    pub memory: u64,
}

impl Budget {
    /// Share of the memory limit given to jobs; the rest is left for raed
    /// itself and the page cache.
    const MEMORY_SHARE: f64 = 0.9;

    /// What this process may use: the tightest CPU and memory limits of
    /// its cgroup and every cgroup above it (cgroup v2), or, without
    /// limits, the whole machine.
    pub fn detect() -> Budget {
        let path = std::fs::read_to_string("/proc/self/cgroup")
            .ok()
            .and_then(|s| {
                s.lines()
                    .find_map(|l| l.strip_prefix("0::"))
                    .map(str::to_string)
            })
            .unwrap_or_default();
        let machine = Budget {
            cores: std::thread::available_parallelism().map_or(1, |n| n.get()) as f64,
            memory: meminfo_total().unwrap_or(1 << 30),
        };
        Budget::from_cgroups(std::path::Path::new("/sys/fs/cgroup"), &path, machine)
    }

    /// `machine`, lowered by the limits found in the cgroup `path` under
    /// `root` and its ancestors.
    pub fn from_cgroups(root: &std::path::Path, path: &str, machine: Budget) -> Budget {
        let mut cores = machine.cores;
        let mut memory = machine.memory;
        let mut dir = root.join(path.trim_start_matches('/'));
        loop {
            // cpu.max: "max 100000" (no limit) or "400000 100000" (4 cores).
            if let Ok(s) = std::fs::read_to_string(dir.join("cpu.max")) {
                let mut it = s.split_whitespace();
                if let (Some(Ok(quota)), Some(Ok(period))) = (
                    it.next().map(str::parse::<f64>),
                    it.next().map(str::parse::<f64>),
                ) && period > 0.0
                {
                    cores = cores.min(quota / period);
                }
            }
            // memory.max: "max" or a number of bytes.
            if let Ok(Ok(max)) =
                std::fs::read_to_string(dir.join("memory.max")).map(|s| s.trim().parse::<u64>())
            {
                memory = memory.min(max);
            }
            if dir == root || !dir.pop() || !dir.starts_with(root) {
                break;
            }
        }
        Budget {
            cores,
            memory: (memory as f64 * Budget::MEMORY_SHARE) as u64,
        }
    }
}

fn meminfo_total() -> Option<u64> {
    let s = std::fs::read_to_string("/proc/meminfo").ok()?;
    let kib: u64 = s
        .lines()
        .find_map(|l| l.strip_prefix("MemTotal:"))?
        .trim()
        .trim_end_matches("kB")
        .trim()
        .parse()
        .ok()?;
    Some(kib * 1024)
}

/// What is really happening, as opposed to what was predicted.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Reading {
    /// Memory the cgroup uses now (raed and every job in it).
    pub memory_used: Option<u64>,
    /// Share of the time (0–100) since the last reading that some task was
    /// stalled waiting for memory (PSI "some").
    pub memory_stall_pct: Option<f64>,
}

/// A source of readings. The real one reads a cgroup; tests use fakes.
pub trait Gauge: Send + std::fmt::Debug {
    fn read(&mut self) -> Reading;
}

/// Reads `memory.current` and `memory.pressure` of a cgroup directory.
#[derive(Debug)]
pub struct CgroupGauge {
    dir: std::path::PathBuf,
    /// The last PSI total (microseconds stalled) and when it was read.
    last: Option<(std::time::Instant, u64)>,
}

impl CgroupGauge {
    /// The cgroup this process runs in, if its files can be read.
    pub fn own() -> Option<CgroupGauge> {
        let path = std::fs::read_to_string("/proc/self/cgroup").ok()?;
        let path = path.lines().find_map(|l| l.strip_prefix("0::"))?;
        let dir = std::path::Path::new("/sys/fs/cgroup").join(path.trim_start_matches('/'));
        dir.join("memory.current")
            .exists()
            .then_some(CgroupGauge { dir, last: None })
    }

    pub fn at(dir: impl Into<std::path::PathBuf>) -> CgroupGauge {
        CgroupGauge {
            dir: dir.into(),
            last: None,
        }
    }
}

impl Gauge for CgroupGauge {
    fn read(&mut self) -> Reading {
        self.read_at(std::time::Instant::now())
    }
}

impl CgroupGauge {
    /// `read`, as if it were `now` (tests pass exact times instead of
    /// sleeping, which a busy machine stretches).
    pub fn read_at(&mut self, now: std::time::Instant) -> Reading {
        let memory_used = std::fs::read_to_string(self.dir.join("memory.current"))
            .ok()
            .and_then(|s| s.trim().parse().ok());
        // "some avg10=0.00 avg60=0.00 avg300=0.00 total=123456": the total
        // only grows; its growth over the time since the last reading is the
        // stall share now (avg10 would lag by seconds).
        let total: Option<u64> = std::fs::read_to_string(self.dir.join("memory.pressure"))
            .ok()
            .and_then(|s| {
                s.lines()
                    .find(|l| l.starts_with("some"))?
                    .split_whitespace()
                    .find_map(|f| f.strip_prefix("total="))?
                    .parse()
                    .ok()
            });
        let memory_stall_pct = match (total, self.last) {
            (Some(total), Some((then, before))) => {
                let elapsed = now.duration_since(then).as_micros().max(1) as f64;
                Some(total.saturating_sub(before) as f64 * 100.0 / elapsed)
            }
            _ => None,
        };
        if let Some(total) = total {
            self.last = Some((now, total));
        }
        Reading {
            memory_used,
            memory_stall_pct,
        }
    }
}

/// A job waiting to start, as admission sees it.
#[derive(Debug, Clone)]
pub struct Candidate<'a> {
    pub name: &'a str,
    /// How long it has been waiting.
    pub waited: Duration,
}

/// Decides which waiting jobs start. Call [`Admission::round`] once per
/// claim, offer candidates in queue order with [`Admission::fits`], and
/// report starts and ends with [`Admission::started`] / [`Admission::ended`].
#[derive(Debug)]
pub struct Admission {
    pub budget: Budget,
    pub estimator: Estimator,
    /// A candidate that waited this long and doesn't fit holds back
    /// everything behind it until it fits, so it can't starve.
    pub reserve_after: Duration,
    /// Admitted by `fits`, not started yet: what each was charged.
    admitted: Vec<Charge>,
    /// Running jobs, by the id the runner gives, and what each was charged.
    running: HashMap<u64, Charge>,
    in_use: Needs,
    /// Set during a round once a starving candidate didn't fit.
    holding: bool,
    /// Never-seen names with a run admitted or running.
    probing: HashMap<String, usize>,
    /// What is really used, read every `READ_EVERY` (see `with_gauge`).
    gauge: Option<Box<dyn Gauge>>,
    reading: Reading,
    last_read: Option<std::time::Instant>,
    /// Memory charged to jobs admitted since the last reading: they may not
    /// show in it yet.
    recent_memory: u64,
    /// Above this memory stall share, nothing new starts.
    pub stall_limit_pct: f64,
}

/// How often the gauge is read. Claims can be milliseconds apart; a stall
/// measured over a few milliseconds says little.
const READ_EVERY: Duration = Duration::from_millis(250);

/// What an admitted job was counted as using: exactly this is given back
/// when it ends, even if the prediction for its name changed meanwhile.
#[derive(Debug, Clone)]
struct Charge {
    name: String,
    need: Needs,
    /// Admitted as the one run of a never-seen name.
    probe: bool,
}

impl Admission {
    pub fn new(budget: Budget) -> Admission {
        Admission {
            budget,
            estimator: Estimator::new(20),
            reserve_after: Duration::from_secs(10),
            admitted: Vec::new(),
            running: HashMap::new(),
            in_use: Needs::ZERO,
            holding: false,
            probing: HashMap::new(),
            gauge: None,
            reading: Reading::default(),
            last_read: None,
            recent_memory: 0,
            stall_limit_pct: 5.0,
        }
    }

    /// Also checks what is really happening, not only what was predicted:
    /// free memory is at most the budget minus what the gauge says is used,
    /// and while memory stalls exceed `stall_limit_pct`, nothing starts.
    pub fn with_gauge(mut self, gauge: Box<dyn Gauge>) -> Admission {
        self.gauge = Some(gauge);
        self
    }

    /// Whether memory pressure stops all starts now.
    pub fn braking(&self) -> bool {
        self.reading
            .memory_stall_pct
            .is_some_and(|pct| pct > self.stall_limit_pct)
    }

    fn read_gauge(&mut self) {
        let Some(gauge) = self.gauge.as_mut() else {
            return;
        };
        if self.last_read.is_some_and(|t| t.elapsed() < READ_EVERY) {
            return;
        }
        self.reading = gauge.read();
        self.last_read = Some(std::time::Instant::now());
        self.recent_memory = 0;
    }

    /// Expected needs of a run of `name`. A job bigger than the whole
    /// budget is treated as exactly the budget, so it runs, alone, instead
    /// of never.
    fn expected(&self, name: &str) -> Option<Needs> {
        self.estimator.predict(name).map(|n| Needs {
            cores: n.cores.min(self.budget.cores),
            memory: n.memory.min(self.budget.memory),
        })
    }

    /// Starts a new round of offers (one claim). Anything admitted in an
    /// earlier round but never started (the claim failed, or the job
    /// couldn't start) is given back first.
    pub fn round(&mut self) {
        self.holding = false;
        for charge in std::mem::take(&mut self.admitted) {
            self.give_back(&charge);
        }
        self.read_gauge();
    }

    /// Whether `c` may start now. If it may, its expected needs are counted
    /// as in use until [`Admission::ended`] (or [`Admission::declined`] if
    /// it doesn't start after all).
    pub fn fits(&mut self, c: &Candidate) -> bool {
        if self.holding || self.braking() {
            return false;
        }
        let Some(need) = self.expected(c.name) else {
            // Never seen: let one run at a time, to learn what it needs.
            let probes = self.probing.entry(c.name.to_string()).or_default();
            if *probes > 0 {
                return false;
            }
            *probes += 1;
            self.admitted.push(Charge {
                name: c.name.to_string(),
                need: Needs::ZERO,
                probe: true,
            });
            return true;
        };
        let free_cores = self.budget.cores - self.in_use.cores;
        let mut free_memory = self.budget.memory.saturating_sub(self.in_use.memory);
        // Jobs may use more than predicted: never count on memory the gauge
        // says is in use (plus what was just admitted and may not show yet).
        if let Some(used) = self.reading.memory_used {
            free_memory =
                free_memory.min(self.budget.memory.saturating_sub(used + self.recent_memory));
        }
        // A little slack on CPU: predictions are rounded measurements.
        if need.cores <= free_cores + 0.05 && need.memory <= free_memory {
            self.in_use.cores += need.cores;
            self.in_use.memory += need.memory;
            self.recent_memory += need.memory;
            self.admitted.push(Charge {
                name: c.name.to_string(),
                need,
                probe: false,
            });
            return true;
        }
        if c.waited >= self.reserve_after {
            self.holding = true;
        }
        false
    }

    /// A job of `name` admitted by `fits` was started under `id`.
    pub fn started(&mut self, id: u64, name: &str) {
        if let Some(charge) = self.take_admitted(name) {
            self.running.insert(id, charge);
        }
    }

    /// A job of `name` admitted by `fits` didn't start after all.
    pub fn declined(&mut self, name: &str) {
        if let Some(charge) = self.take_admitted(name) {
            self.give_back(&charge);
        }
    }

    /// The job started under `id` ended, having used `used` (`None`: no
    /// measurement, e.g. it never ran).
    pub fn ended(&mut self, id: u64, used: Option<Needs>) {
        let Some(charge) = self.running.remove(&id) else {
            return;
        };
        self.give_back(&charge);
        if let Some(used) = used {
            self.estimator.observe(&charge.name, used);
        }
    }

    fn take_admitted(&mut self, name: &str) -> Option<Charge> {
        let i = self.admitted.iter().position(|c| c.name == name)?;
        Some(self.admitted.remove(i))
    }

    fn give_back(&mut self, charge: &Charge) {
        if charge.probe {
            self.unprobe(&charge.name);
        } else {
            self.release(charge.need);
        }
    }

    /// Expected use of everything running now.
    pub fn in_use(&self) -> Needs {
        self.in_use
    }

    fn release(&mut self, need: Needs) {
        self.in_use.cores = (self.in_use.cores - need.cores).max(0.0);
        self.in_use.memory = self.in_use.memory.saturating_sub(need.memory);
    }

    fn unprobe(&mut self, name: &str) {
        if let Some(probes) = self.probing.get_mut(name) {
            *probes = probes.saturating_sub(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: u64 = 1 << 20;

    fn needs(cores: f64, mib: u64) -> Needs {
        Needs {
            cores,
            memory: mib * MIB,
        }
    }

    fn waiting(name: &str, secs: u64) -> Candidate<'_> {
        Candidate {
            name,
            waited: Duration::from_secs(secs),
        }
    }

    #[test]
    fn cpu_is_a_high_percentile_and_memory_the_maximum() {
        let mut e = Estimator::new(20);
        assert_eq!(e.predict("encode"), None);
        for i in 0..20 {
            // 19 runs on 2 cores, one on 4; memory peaks once at 900 MiB.
            let cores = if i == 7 { 4.0 } else { 2.0 };
            let mib = if i == 3 { 900 } else { 200 };
            e.observe("encode", needs(cores, mib));
        }
        assert_eq!(e.predict("encode"), Some(needs(2.0, 900)));
        e.observe("encode", needs(4.0, 200));
        assert_eq!(
            e.predict("encode").unwrap().cores,
            4.0,
            "2 of 20 runs used 4"
        );
    }

    #[test]
    fn only_the_last_runs_count() {
        let mut e = Estimator::new(3);
        e.observe("job", needs(1.0, 1000));
        for _ in 0..3 {
            e.observe("job", needs(1.0, 100));
        }
        assert_eq!(e.predict("job").unwrap().memory, 100 * MIB);
    }

    #[test]
    fn measured_cores_are_cpu_time_over_wall_time() {
        let n = Needs::measured(Duration::from_secs(6), Duration::from_secs(3), 5);
        assert_eq!((n.cores, n.memory), (2.0, 5));
        assert_eq!(
            Needs::measured(Duration::ZERO, Duration::ZERO, 0).cores,
            0.0
        );
    }

    fn learned(budget: Budget, known: &[(&str, Needs)]) -> Admission {
        let mut a = Admission::new(budget);
        for (name, n) in known {
            a.estimator.observe(name, *n);
        }
        a
    }

    #[test]
    fn jobs_start_while_they_fit_and_not_after() {
        let budget = Budget {
            cores: 4.0,
            memory: 3000 * MIB,
        };
        let mut a = learned(
            budget,
            &[("bigmem", needs(0.0, 1200)), ("encode", needs(2.0, 200))],
        );
        a.round();
        assert!(a.fits(&waiting("bigmem", 0)));
        assert!(a.fits(&waiting("bigmem", 0)));
        assert!(
            !a.fits(&waiting("bigmem", 0)),
            "a third 1.2 GiB doesn't fit in 3 GiB"
        );
        assert!(a.fits(&waiting("encode", 0)));
        assert!(a.fits(&waiting("encode", 0)));
        assert!(!a.fits(&waiting("encode", 0)), "4 cores are used");
        assert_eq!(a.in_use(), needs(4.0, 2800));
    }

    #[test]
    fn a_never_seen_job_runs_alone_until_measured() {
        let mut a = Admission::new(Budget {
            cores: 4.0,
            memory: 3000 * MIB,
        });
        a.round();
        assert!(a.fits(&waiting("mystery", 0)));
        assert!(!a.fits(&waiting("mystery", 0)), "one probe at a time");
        a.started(1, "mystery");
        a.ended(1, Some(needs(0.5, 100)));
        a.round();
        assert!(a.fits(&waiting("mystery", 0)));
        assert!(
            a.fits(&waiting("mystery", 0)),
            "measured: now as many as fit"
        );
    }

    #[test]
    fn a_big_job_that_waited_too_long_holds_back_the_small_ones() {
        let mut a = learned(
            Budget {
                cores: 4.0,
                memory: 3000 * MIB,
            },
            &[("big", needs(4.0, 100)), ("small", needs(1.0, 100))],
        );
        a.round();
        assert!(a.fits(&waiting("small", 0)));
        // "big" needs all 4 cores; 1 is taken. Not waiting long: small jobs
        // may pass it.
        assert!(!a.fits(&waiting("big", 1)));
        assert!(a.fits(&waiting("small", 0)));
        // Waiting long enough: nothing passes it any more this round.
        assert!(!a.fits(&waiting("big", 11)));
        assert!(!a.fits(&waiting("small", 0)), "held back for the big job");
    }

    #[test]
    fn a_job_bigger_than_the_machine_runs_alone_instead_of_never() {
        let mut a = learned(
            Budget {
                cores: 4.0,
                memory: 3000 * MIB,
            },
            &[("huge", needs(8.0, 5000))],
        );
        a.round();
        assert!(a.fits(&waiting("huge", 0)));
        assert!(!a.fits(&waiting("huge", 0)));
    }

    #[test]
    fn a_job_gives_back_what_it_was_charged_even_if_the_prediction_changed() {
        let mut a = learned(
            Budget {
                cores: 4.0,
                memory: 3000 * MIB,
            },
            &[("job", needs(1.0, 100))],
        );
        a.round();
        assert!(a.fits(&waiting("job", 0)), "charged 1 core");
        // Between admission and start, another run says it needs 3 cores.
        a.estimator.observe("job", needs(3.0, 100));
        a.started(1, "job");
        assert!(a.fits(&waiting("job", 0)), "charged 3 cores");
        a.started(2, "job");
        assert_eq!(a.in_use().cores, 4.0);
        // Job 1 ends: exactly its 1 core comes back, job 2's 3 stay in use.
        // (Recomputing at start would have charged job 1 with 3 and given
        // back 3 here, leaving 1 core counted for a job that holds 3.)
        a.ended(1, None);
        assert_eq!(a.in_use().cores, 3.0);
    }

    #[test]
    fn the_budget_is_the_tightest_limit_of_the_cgroup_and_its_parents() {
        let root = std::env::temp_dir().join(format!("rae-fake-cgroup-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let leaf = root.join("user.slice/app.slice/run.scope");
        std::fs::create_dir_all(&leaf).unwrap();
        // The slice allows 6 cores; the scope 4 cores and 3 GiB.
        std::fs::write(root.join("user.slice/cpu.max"), "600000 100000\n").unwrap();
        std::fs::write(root.join("user.slice/memory.max"), "max\n").unwrap();
        std::fs::write(leaf.join("cpu.max"), "400000 100000\n").unwrap();
        std::fs::write(leaf.join("memory.max"), format!("{}\n", 3000 * MIB)).unwrap();
        let machine = Budget {
            cores: 12.0,
            memory: 12000 * MIB,
        };
        let b = Budget::from_cgroups(&root, "/user.slice/app.slice/run.scope", machine);
        assert_eq!(b.cores, 4.0);
        assert_eq!(b.memory, 2700 * MIB, "90 % of 3000 MiB");
        // No limits anywhere: the whole machine.
        let none = Budget::from_cgroups(&root, "/user.slice/app.slice", machine);
        assert_eq!(none.cores, 6.0, "the slice's limit still applies");
        assert_eq!(none.memory, 10800 * MIB);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[derive(Debug)]
    struct Fake(Reading);
    impl Gauge for Fake {
        fn read(&mut self) -> Reading {
            self.0
        }
    }

    fn with_reading(reading: Reading) -> Admission {
        learned(
            Budget {
                cores: 8.0,
                memory: 1000 * MIB,
            },
            &[("job", needs(0.5, 100))],
        )
        .with_gauge(Box::new(Fake(reading)))
    }

    #[test]
    fn memory_pressure_stops_every_start() {
        let mut stalled = with_reading(Reading {
            memory_used: Some(0),
            memory_stall_pct: Some(20.0),
        });
        stalled.round();
        assert!(stalled.braking());
        assert!(!stalled.fits(&waiting("job", 0)));
        assert!(!stalled.fits(&waiting("never seen", 0)), "probes too");
        let mut calm = with_reading(Reading {
            memory_used: Some(0),
            memory_stall_pct: Some(1.0),
        });
        calm.round();
        assert!(calm.fits(&waiting("job", 0)));
    }

    #[test]
    fn memory_really_in_use_counts_even_when_predictions_say_it_is_free() {
        // Predictions: nothing running. Reality: 800 MiB used of 1000.
        let mut a = with_reading(Reading {
            memory_used: Some(800 * MIB),
            memory_stall_pct: None,
        });
        a.round();
        assert!(a.fits(&waiting("job", 0)), "100 of the 200 really free");
        assert!(a.fits(&waiting("job", 0)), "the other 100");
        assert!(
            !a.fits(&waiting("job", 0)),
            "just admitted jobs count before they show in the reading"
        );
    }

    #[test]
    fn the_cgroup_gauge_reads_memory_and_the_stall_share_since_last_time() {
        let dir = std::env::temp_dir().join(format!("rae-fake-gauge-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let pressure = |total: u64| {
            format!(
                "some avg10=0.00 avg60=0.00 avg300=0.00 total={total}\n\
                 full avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
            )
        };
        std::fs::write(dir.join("memory.current"), "123456789\n").unwrap();
        std::fs::write(dir.join("memory.pressure"), pressure(1_000_000)).unwrap();
        let mut g = CgroupGauge::at(&dir);
        let t0 = std::time::Instant::now();
        let first = g.read_at(t0);
        assert_eq!(first.memory_used, Some(123_456_789));
        assert_eq!(first.memory_stall_pct, None, "no earlier total to compare");
        // 100 ms of stall in 200 ms: 50 %, exactly (no sleeping: a busy
        // machine stretched a real 200 ms sleep and failed this test once).
        std::fs::write(dir.join("memory.pressure"), pressure(1_100_000)).unwrap();
        let pct = g
            .read_at(t0 + Duration::from_millis(200))
            .memory_stall_pct
            .unwrap();
        assert_eq!(pct, 50.0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn ending_and_declining_give_the_room_back() {
        let mut a = learned(
            Budget {
                cores: 2.0,
                memory: 1000 * MIB,
            },
            &[("job", needs(2.0, 100))],
        );
        a.round();
        assert!(a.fits(&waiting("job", 0)));
        a.declined("job");
        assert!(a.fits(&waiting("job", 0)), "declined: room is free again");
        a.started(7, "job");
        a.round();
        assert!(!a.fits(&waiting("job", 0)));
        a.ended(7, Some(needs(2.0, 100)));
        a.round();
        assert!(a.fits(&waiting("job", 0)));
    }
}
