//! Replays the same seeded allocation trace against each allocator.
//!
//! Run with: cargo bench --bench allocators

use std::time::Duration;

use runtime::measure::stats::fmt_bytes;
use runtime::memory::trace::replay;
use runtime::{Arena, RawAllocator, SizeClassAllocator, SystemAllocator, Trace};

const SEED: u64 = 42;
const ALLOCATIONS: usize = 1_000_000;
const RUNS: usize = 5;

/// Minor page faults so far: times the kernel had to provide a fresh page the
/// first time this process touched it.
fn page_faults() -> u64 {
    // SAFETY: getrusage only writes into the struct we pass.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
    usage.ru_minflt as u64
}

struct Result {
    name: &'static str,
    time: Duration,
    faults: u64,
    memory: String,
}

/// Builds a fresh allocator for each run, replays the trace, and keeps the
/// median time and page-fault count, plus a memory description of the last run.
fn measure<A: RawAllocator>(
    trace: &Trace,
    make: impl Fn() -> A,
    memory: impl Fn(&A) -> String,
) -> Result {
    let mut times = Vec::new();
    let mut faults = Vec::new();
    let mut last = None;
    for _ in 0..RUNS {
        let allocator = make();
        let before = page_faults();
        times.push(replay(trace, &allocator, false).expect("replay failed"));
        faults.push(page_faults() - before);
        last = Some(allocator);
    }
    times.sort();
    faults.sort();
    let allocator = last.unwrap();
    Result {
        name: allocator.name(),
        time: times[RUNS / 2],
        faults: faults[RUNS / 2],
        memory: memory(&allocator),
    }
}

fn main() {
    let trace = Trace::generate(SEED, ALLOCATIONS);
    println!(
        "trace: seed {SEED}, {} allocations, {} frees, {} allocated in total, peak live {}",
        trace.allocations,
        trace.ops.len() - trace.allocations,
        fmt_bytes(trace.total_bytes),
        fmt_bytes(trace.peak_live_bytes)
    );
    println!("median of {RUNS} runs\n");

    let results = [
        measure(
            &trace,
            || SystemAllocator,
            |_| "not visible from here".into(),
        ),
        measure(
            &trace,
            || Arena::new(trace.total_bytes as usize + trace.allocations * 16),
            |a| format!("{} (never reused)", fmt_bytes(a.used() as u64)),
        ),
        measure(
            &trace,
            || SizeClassAllocator::new(1 << 32),
            |a| {
                let s = a.stats();
                format!(
                    "{} in {} slabs, {:.1}% lost to rounding",
                    fmt_bytes(s.slab_bytes()),
                    s.slabs,
                    s.internal_fragmentation() * 100.0
                )
            },
        ),
    ];

    let ops = trace.ops.len() as f64;
    println!(
        "{:<16} {:>10} {:>8} {:>12}  memory",
        "allocator", "time", "ns/op", "page faults"
    );
    for r in results {
        println!(
            "{:<16} {:>10.2?} {:>8.1} {:>12}  {}",
            r.name,
            r.time,
            r.time.as_nanos() as f64 / ops,
            r.faults,
            r.memory
        );
    }
}
