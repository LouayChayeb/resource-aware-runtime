//! A resource-aware execution runtime: a worker pool that schedules jobs,
//! measures what each one uses, enforces limits, and comes with its own
//! memory allocators.
//!
//! - `exec`: jobs, the worker pool, scheduling policies
//! - `measure`: per-job CPU and memory, run summaries
//! - `memory`: arena, size-class and thread-cached allocators
//! - `isolation`: process jobs with rlimits and cgroups
//! - `store`: job history in SQLite or PostgreSQL
//! - `sync`: lock-free queue and cache-line padding

pub mod exec;
pub mod isolation;
pub mod measure;
pub mod memory;
pub mod service;
pub mod store;
pub mod sync;

pub use exec::job::{JobId, JobReport, Outcome, Priority, Requirements, SubmitError};
pub use exec::pool::{MetricsHandle, PoolConfig, WorkerPool};
pub use exec::scheduler::{Fifo, PriorityAging, PriorityAgingScan, Scheduler, SkipAhead};
pub use exec::steal::{Mode, StealPool, StealStats};
pub use isolation::cgroup::{CgroupLimits, CgroupStats};
pub use isolation::process::{
    ExitKind, ProcessLimits, ProcessReport, run_process, run_process_cancellable,
};
pub use measure::http::MetricsServer;
pub use measure::resources::Usage;
pub use measure::stats::{Percentiles, Summary};
pub use memory::allocator::{RawAllocator, SystemAllocator};
pub use memory::arena::{Arena, scratch};
pub use memory::size_class::SizeClassAllocator;
pub use memory::thread_cache::{SharedSizeClasses, ThreadCache};
pub use memory::trace::Trace;
pub use store::pg_queue::PgQueue;
pub use store::postgres::PgStore;
pub use store::queue::{
    Backoff, CancelOutcome, DurableQueue, EnqueueOptions, Enqueued, GroupLimits, JobOutput,
    JobQueue, ListFilter, ProcessSpec, RetryOutcome, Schedule,
};
pub use store::runner::run_queue;
pub use store::sqlite::SqliteStore;
pub use store::{HistoryStore, RunId};
pub use sync::CachePadded;
pub use sync::ring::RingQueue;

/// Every program that uses this crate (the demo, examples, benchmarks and
/// tests) gets the counting allocator, so per-job memory numbers are real.
/// Underneath it is glibc's malloc, or this crate's own thread-cached
/// allocator with `--features thread-cache-alloc`.
#[cfg(not(feature = "thread-cache-alloc"))]
#[global_allocator]
static ALLOCATOR: measure::resources::TrackingAllocator =
    measure::resources::TrackingAllocator(std::alloc::System);

#[cfg(feature = "thread-cache-alloc")]
#[global_allocator]
static ALLOCATOR: measure::resources::TrackingAllocator<memory::global::ThreadCachedAlloc> =
    measure::resources::TrackingAllocator(memory::global::ThreadCachedAlloc);

/// Which allocator sits under every `Box`, `Vec` and `String` in this build.
pub const GLOBAL_ALLOCATOR: &str = if cfg!(feature = "thread-cache-alloc") {
    "thread-cached size classes (this crate)"
} else {
    "glibc malloc"
};
