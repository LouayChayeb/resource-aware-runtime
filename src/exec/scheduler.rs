//! Scheduling policies: which waiting job a free worker starts next.
//!
//! The pool calls `pick` while holding its lock, every time a worker is free,
//! and passes the memory that is still unreserved. A policy returns a job that
//! fits, or `None` to make the worker wait.
//!
//! Every policy must return `Some` when it is non-empty and `free_memory` is
//! the whole budget (nothing running). Otherwise every worker would wait
//! forever. The pool guarantees no single job is bigger than the budget.

use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

use crate::exec::job::{Job, JobId};

/// A job waiting in a scheduler.
pub struct Pending {
    pub job: Job,
    pub submitted: Instant,
    /// How many times a later job was started ahead of this one because this
    /// one didn't fit. Used to stop big jobs from starving.
    pub skipped: u32,
}

impl Pending {
    pub fn new(job: Job) -> Self {
        Pending {
            job,
            submitted: Instant::now(),
            skipped: 0,
        }
    }

    fn memory(&self) -> u64 {
        self.job.requirements.memory
    }

    fn fits(&self, free_memory: u64) -> bool {
        self.memory() <= free_memory
    }
}

pub trait Scheduler: Send {
    fn name(&self) -> &'static str;
    fn push(&mut self, job: Pending);
    /// The next job to start, or `None` if nothing should start right now.
    fn pick(&mut self, free_memory: u64, now: Instant) -> Option<Pending>;
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Strict arrival order. If the oldest job doesn't fit, nothing starts
/// (head-of-line blocking), but no job ever waits behind a later one.
#[derive(Default)]
pub struct Fifo {
    queue: VecDeque<Pending>,
}

impl Scheduler for Fifo {
    fn name(&self) -> &'static str {
        "fifo"
    }

    fn push(&mut self, job: Pending) {
        self.queue.push_back(job);
    }

    fn pick(&mut self, free_memory: u64, _now: Instant) -> Option<Pending> {
        if self.queue.front()?.fits(free_memory) {
            self.queue.pop_front()
        } else {
            None
        }
    }

    fn len(&self) -> usize {
        self.queue.len()
    }
}

/// Arrival order, but when the oldest job doesn't fit, the first later job
/// that does fit may go ahead. The oldest job can be passed at most
/// `max_skips` times. After that, everything waits until it fits, so a big job
/// can't be starved by a stream of small ones.
pub struct SkipAhead {
    queue: VecDeque<Pending>,
    max_skips: u32,
}

impl SkipAhead {
    pub fn new(max_skips: u32) -> Self {
        SkipAhead {
            queue: VecDeque::new(),
            max_skips,
        }
    }
}

impl Scheduler for SkipAhead {
    fn name(&self) -> &'static str {
        "skip-ahead"
    }

    fn push(&mut self, job: Pending) {
        self.queue.push_back(job);
    }

    fn pick(&mut self, free_memory: u64, _now: Instant) -> Option<Pending> {
        let front = self.queue.front_mut()?;
        if front.fits(free_memory) {
            return self.queue.pop_front();
        }
        if front.skipped >= self.max_skips {
            return None;
        }
        let index = self.queue.iter().position(|p| p.fits(free_memory))?;
        self.queue[0].skipped += 1;
        self.queue.remove(index)
    }

    fn len(&self) -> usize {
        self.queue.len()
    }
}

/// Highest priority first, oldest first within a priority. A waiting job
/// gains one priority level for every `aging` it has waited, so low-priority
/// jobs can't wait forever. If the top job doesn't fit, the best job that
/// does fit may go ahead, limited by `max_skips` as in `SkipAhead`.
///
/// Picking costs O(log n): jobs sit in an ordered tree (`BTreeMap`). A tree
/// needs keys that never change, but aging changes priorities all the time.
/// The trick is to sort by a *virtual submit time* instead:
///
/// ```text
/// effective(now) = priority + (now - submitted) / aging
/// a beats b   ⇔  priority_a + (now - submitted_a)/aging > priority_b + (now - submitted_b)/aging
///             ⇔  submitted_a - priority_a·aging < submitted_b - priority_b·aging
/// ```
///
/// `now` cancels out: the job with the smallest `submitted - priority·aging`
/// is always the best one, at any moment. So that is the key. A High job
/// (priority 2) behaves as if it had arrived `2·aging` earlier than it did.
///
/// Unlike `PriorityAgingScan`, aging is continuous rather than in whole
/// levels, so the exact moment an old Low job overtakes a new High one can
/// differ by up to one `aging` interval.
pub struct PriorityAging {
    queue: BTreeMap<(i128, i128, JobId), Pending>,
    /// Times are measured from here so they fit in a signed number.
    origin: Instant,
    aging_nanos: i128,
    max_skips: u32,
}

impl PriorityAging {
    pub fn new(aging: Duration, max_skips: u32) -> Self {
        assert!(!aging.is_zero(), "aging interval must be greater than zero");
        PriorityAging {
            queue: BTreeMap::new(),
            origin: Instant::now(),
            aging_nanos: aging.as_nanos() as i128,
            max_skips,
        }
    }

    /// Virtual submit time (smaller runs first). Ties go to the job that
    /// really arrived first, then to the lower id.
    fn key(&self, p: &Pending) -> (i128, i128, JobId) {
        let submitted = if p.submitted >= self.origin {
            (p.submitted - self.origin).as_nanos() as i128
        } else {
            -((self.origin - p.submitted).as_nanos() as i128)
        };
        let boost = p.job.requirements.priority as i128 * self.aging_nanos;
        (submitted - boost, submitted, p.job.id)
    }
}

impl Scheduler for PriorityAging {
    fn name(&self) -> &'static str {
        "priority+aging"
    }

    fn push(&mut self, job: Pending) {
        let key = self.key(&job);
        self.queue.insert(key, job);
    }

    fn pick(&mut self, free_memory: u64, _now: Instant) -> Option<Pending> {
        let top = self.queue.first_entry()?;
        if top.get().fits(free_memory) {
            return Some(top.remove());
        }
        if top.get().skipped >= self.max_skips {
            return None;
        }
        // The best job that fits: walk in priority order. Only happens when
        // the top job doesn't fit, so the common path stays O(log n).
        let next = self
            .queue
            .iter()
            .skip(1)
            .find(|(_, p)| p.fits(free_memory))
            .map(|(k, _)| *k)?;
        self.queue.first_entry()?.get_mut().skipped += 1;
        self.queue.remove(&next)
    }

    fn len(&self) -> usize {
        self.queue.len()
    }
}

/// The first version of `PriorityAging`: every pick scans the whole queue,
/// O(n). Kept to compare against (see `benches/scheduler.rs`).
pub struct PriorityAgingScan {
    queue: Vec<Pending>,
    aging: Duration,
    max_skips: u32,
}

impl PriorityAgingScan {
    pub fn new(aging: Duration, max_skips: u32) -> Self {
        assert!(!aging.is_zero(), "aging interval must be greater than zero");
        PriorityAgingScan {
            queue: Vec::new(),
            aging,
            max_skips,
        }
    }

    /// Base priority plus one level per `aging` waited.
    fn effective_priority(&self, p: &Pending, now: Instant) -> u128 {
        let waited = now.saturating_duration_since(p.submitted);
        p.job.requirements.priority as u128 + waited.as_nanos() / self.aging.as_nanos()
    }

    /// Index of the best job among those `allowed`: highest effective
    /// priority, then oldest.
    fn best(&self, now: Instant, allowed: impl Fn(&Pending) -> bool) -> Option<usize> {
        self.queue
            .iter()
            .enumerate()
            .filter(|(_, p)| allowed(p))
            .max_by(|(_, a), (_, b)| {
                self.effective_priority(a, now)
                    .cmp(&self.effective_priority(b, now))
                    // Older (earlier `submitted`, lower id) wins a tie, so
                    // compare them reversed.
                    .then(b.submitted.cmp(&a.submitted))
                    .then(b.job.id.cmp(&a.job.id))
            })
            .map(|(i, _)| i)
    }
}

impl Scheduler for PriorityAgingScan {
    fn name(&self) -> &'static str {
        "priority+aging (scan)"
    }

    fn push(&mut self, job: Pending) {
        self.queue.push(job);
    }

    fn pick(&mut self, free_memory: u64, now: Instant) -> Option<Pending> {
        let top = self.best(now, |_| true)?;
        if self.queue[top].fits(free_memory) {
            return Some(self.queue.remove(top));
        }
        if self.queue[top].skipped >= self.max_skips {
            return None;
        }
        let next = self.best(now, |p| p.fits(free_memory))?;
        self.queue[top].skipped += 1;
        Some(self.queue.remove(next))
    }

    fn len(&self) -> usize {
        self.queue.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::job::{Priority, Requirements};

    fn pending(id: u64, memory: u64, priority: Priority) -> Pending {
        Pending::new(Job {
            id,
            name: format!("job-{id}"),
            requirements: Requirements { memory, priority },
            work: Box::new(|| {}),
        })
    }

    fn drain(s: &mut dyn Scheduler, free: u64) -> Vec<u64> {
        let now = Instant::now();
        std::iter::from_fn(|| s.pick(free, now).map(|p| p.job.id)).collect()
    }

    #[test]
    fn fifo_keeps_arrival_order() {
        let mut s = Fifo::default();
        for id in 0..3 {
            s.push(pending(id, 0, Priority::Normal));
        }
        assert_eq!(drain(&mut s, 0), vec![0, 1, 2]);
    }

    #[test]
    fn fifo_waits_when_the_front_does_not_fit() {
        let mut s = Fifo::default();
        s.push(pending(0, 80, Priority::Normal));
        s.push(pending(1, 10, Priority::Normal));
        assert!(s.pick(50, Instant::now()).is_none());
        assert_eq!(s.len(), 2);
    }

    #[test]
    fn skip_ahead_passes_a_big_job_a_limited_number_of_times() {
        let mut s = SkipAhead::new(2);
        s.push(pending(0, 80, Priority::Normal));
        for id in 1..=4 {
            s.push(pending(id, 10, Priority::Normal));
        }
        // Only 50 free: job 0 doesn't fit, so two small jobs go ahead...
        assert_eq!(drain(&mut s, 50), vec![1, 2]);
        // ...and then the queue waits for job 0.
        assert_eq!(s.len(), 3);
        assert_eq!(drain(&mut s, 100), vec![0, 3, 4]);
    }

    /// Both priority schedulers, so every priority test runs on each.
    fn priority_schedulers(aging: Duration, max_skips: u32) -> Vec<Box<dyn Scheduler>> {
        vec![
            Box::new(PriorityAging::new(aging, max_skips)),
            Box::new(PriorityAgingScan::new(aging, max_skips)),
        ]
    }

    fn submitted_at(mut p: Pending, at: Instant) -> Pending {
        p.submitted = at;
        p
    }

    #[test]
    fn priority_runs_high_before_normal_before_low() {
        for mut s in priority_schedulers(Duration::from_secs(3600), 0) {
            s.push(pending(0, 0, Priority::Low));
            s.push(pending(1, 0, Priority::Normal));
            s.push(pending(2, 0, Priority::High));
            s.push(pending(3, 0, Priority::High));
            assert_eq!(drain(s.as_mut(), 0), vec![2, 3, 1, 0], "{}", s.name());
        }
    }

    #[test]
    fn aging_lets_an_old_low_job_beat_a_new_high_one() {
        let now = Instant::now();
        for mut s in priority_schedulers(Duration::from_millis(10), 0) {
            // The low job has waited 50 ms (Low 0 + 5 levels = 5), the high
            // job just arrived (High 2 + 0 levels = 2): the low job goes first.
            s.push(submitted_at(
                pending(0, 0, Priority::Low),
                now - Duration::from_millis(50),
            ));
            s.push(submitted_at(pending(1, 0, Priority::High), now));
            assert_eq!(s.pick(0, now).unwrap().job.id, 0, "{}", s.name());
        }
    }

    #[test]
    fn a_short_wait_is_not_enough_to_overtake() {
        let now = Instant::now();
        for mut s in priority_schedulers(Duration::from_millis(10), 0) {
            // 5 ms of waiting is half a level: High (2) still wins.
            s.push(submitted_at(
                pending(0, 0, Priority::Low),
                now - Duration::from_millis(5),
            ));
            s.push(submitted_at(pending(1, 0, Priority::High), now));
            assert_eq!(s.pick(0, now).unwrap().job.id, 1, "{}", s.name());
        }
    }

    #[test]
    fn priority_skips_a_job_that_does_not_fit_a_limited_number_of_times() {
        for mut s in priority_schedulers(Duration::from_secs(3600), 2) {
            s.push(pending(0, 80, Priority::High));
            for id in 1..=4 {
                s.push(pending(id, 10, Priority::Low));
            }
            assert_eq!(drain(s.as_mut(), 50), vec![1, 2], "{}", s.name());
            assert_eq!(drain(s.as_mut(), 100), vec![0, 3, 4], "{}", s.name());
        }
    }

    #[test]
    fn both_priority_schedulers_agree_on_a_random_workload() {
        // Integer priorities and times far apart from each other, so the
        // continuous and level-based aging can't disagree.
        let now = Instant::now();
        let mut rng = crate::memory::trace::SplitMix64::new(3);
        let jobs: Vec<(u64, Priority, u64)> = (0..300)
            .map(|id| {
                let priority =
                    [Priority::Low, Priority::Normal, Priority::High][rng.below(3) as usize];
                (id, priority, rng.below(20) * 1000) // waited, in whole seconds
            })
            .collect();
        let mut orders = Vec::new();
        for mut s in priority_schedulers(Duration::from_millis(1000), 0) {
            for &(id, priority, waited_ms) in &jobs {
                let at = now - Duration::from_millis(waited_ms);
                s.push(submitted_at(pending(id, 0, priority), at));
            }
            orders
                .push(std::iter::from_fn(|| s.pick(0, now).map(|p| p.job.id)).collect::<Vec<_>>());
        }
        assert_eq!(orders[0], orders[1]);
    }

    #[test]
    fn every_policy_starts_something_when_nothing_is_running() {
        let policies: Vec<Box<dyn Scheduler>> = vec![
            Box::new(Fifo::default()),
            Box::new(SkipAhead::new(0)),
            Box::new(PriorityAging::new(Duration::from_millis(1), 0)),
            Box::new(PriorityAgingScan::new(Duration::from_millis(1), 0)),
        ];
        for mut s in policies {
            s.push(pending(0, 100, Priority::Low));
            s.push(pending(1, 10, Priority::High));
            assert!(s.pick(100, Instant::now()).is_some(), "{}", s.name());
        }
    }
}
