//! Cost of one scheduling decision as the queue grows: the scanning priority
//! scheduler (O(n) per pick) vs. the tree-based one (O(log n)).
//!
//! Run with: cargo bench --bench scheduler

use std::time::{Duration, Instant};

use runtime::exec::job::Job;
use runtime::exec::scheduler::Pending;
use runtime::memory::trace::SplitMix64;
use runtime::{Priority, PriorityAging, PriorityAgingScan, Requirements, Scheduler};

/// Picks measured per queue length (each followed by a push, so the queue
/// keeps its length).
const PICKS: usize = 5_000;

fn job(id: u64, rng: &mut SplitMix64) -> Pending {
    let priority = [Priority::Low, Priority::Normal, Priority::High][rng.below(3) as usize];
    Pending::new(Job {
        id,
        name: String::new(),
        requirements: Requirements::default().with_priority(priority),
        work: Box::new(|| {}),
    })
}

/// Average time of one pick + push with `queued` jobs waiting.
fn measure(mut s: Box<dyn Scheduler>, queued: usize) -> Duration {
    let mut rng = SplitMix64::new(1);
    for id in 0..queued as u64 {
        s.push(job(id, &mut rng));
    }
    let start = Instant::now();
    for next in (queued as u64..).take(PICKS) {
        let picked = s
            .pick(u64::MAX, Instant::now())
            .expect("queue is never empty");
        std::hint::black_box(picked.job.id);
        s.push(job(next, &mut rng));
    }
    start.elapsed() / PICKS as u32
}

fn main() {
    let aging = Duration::from_millis(500);
    println!("time per scheduling decision (pick + push), {PICKS} decisions per row\n");
    println!(
        "{:>12} | {:>14} | {:>14} | {:>8}",
        "jobs queued", "scan O(n)", "tree O(log n)", "speedup"
    );
    for queued in [10, 100, 1_000, 10_000, 100_000] {
        let scan = measure(Box::new(PriorityAgingScan::new(aging, 8)), queued);
        let tree = measure(Box::new(PriorityAging::new(aging, 8)), queued);
        println!(
            "{:>12} | {:>14.2?} | {:>14.2?} | {:>7.0}x",
            queued,
            scan,
            tree,
            scan.as_secs_f64() / tree.as_secs_f64()
        );
    }
}
