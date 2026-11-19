//! Several threads allocate at once. Compares glibc, the locked central size
//! classes, and per-thread caches as the thread count grows.
//!
//! Run with: cargo bench --bench threads

use std::sync::Barrier;
use std::thread;
use std::time::Duration;

use runtime::memory::trace::replay;
use runtime::{RawAllocator, SharedSizeClasses, SystemAllocator, Trace};

const ALLOCATIONS_PER_THREAD: usize = 200_000;
const RUNS: usize = 3;

#[derive(Clone, Copy)]
enum Kind {
    System,
    Central,
    Cached,
}

/// Every thread replays its own trace; all start together at a barrier.
/// Returns the slowest thread's time (the wall time of the run) and the
/// number of central locks taken.
fn run(kind: Kind, traces: &[Trace]) -> (Duration, u64) {
    let shared = SharedSizeClasses::new(16 << 30);
    let barrier = Barrier::new(traces.len());
    let slowest = thread::scope(|s| {
        let handles: Vec<_> = traces
            .iter()
            .map(|trace| {
                let (shared, barrier) = (&shared, &barrier);
                s.spawn(move || {
                    let cache = shared.thread_cache();
                    let allocator: &dyn RawAllocator = match kind {
                        Kind::System => &SystemAllocator,
                        Kind::Central => shared,
                        Kind::Cached => &cache,
                    };
                    barrier.wait();
                    replay(trace, allocator, false).expect("replay failed")
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .max()
            .unwrap()
    });
    (slowest, shared.locks_taken())
}

fn main() {
    let cores = thread::available_parallelism().map_or(4, |n| n.get());
    let mut counts = vec![1, 2, 4, 8, cores];
    counts.sort_unstable();
    counts.dedup();

    println!(
        "each thread: {ALLOCATIONS_PER_THREAD} allocations + frees of its own trace; \
         million ops per second, all threads together (median of {RUNS} runs)\n"
    );
    println!(
        "{:>7} | {:>14} | {:>16} {:>11} | {:>14} {:>9}",
        "threads", "system (glibc)", "central, locked", "locks", "thread caches", "locks"
    );

    for &threads in &counts {
        let traces: Vec<Trace> = (0..threads as u64)
            .map(|t| Trace::generate(1000 + t, ALLOCATIONS_PER_THREAD))
            .collect();
        let ops: usize = traces.iter().map(|t| t.ops.len()).sum();

        let mut cells = Vec::new();
        for kind in [Kind::System, Kind::Central, Kind::Cached] {
            let mut samples: Vec<(Duration, u64)> = (0..RUNS).map(|_| run(kind, &traces)).collect();
            samples.sort();
            let (time, locks) = samples[RUNS / 2];
            cells.push((ops as f64 / time.as_secs_f64() / 1e6, locks));
        }
        println!(
            "{:>7} | {:>14.1} | {:>16.1} {:>11} | {:>14.1} {:>9}",
            threads, cells[0].0, cells[1].0, cells[1].1, cells[2].0, cells[2].1
        );
    }
}
