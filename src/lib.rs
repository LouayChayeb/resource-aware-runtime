pub mod job;
pub mod pool;
pub mod resources;
pub mod scheduler;
pub mod stats;

pub use job::{JobId, JobReport, Outcome, Priority, Requirements, SubmitError};
pub use pool::{PoolConfig, WorkerPool};
pub use resources::Usage;
pub use scheduler::{Fifo, PriorityAging, Scheduler, SkipAhead};
pub use stats::{Percentiles, Summary};

/// Every program that uses this crate (the demo, the benchmarks, the tests)
/// gets the counting allocator, so per-job memory numbers are always real.
#[global_allocator]
static ALLOCATOR: resources::TrackingAllocator = resources::TrackingAllocator;
