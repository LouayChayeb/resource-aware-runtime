pub mod job;
pub mod pool;

pub use job::{JobId, JobReport, Outcome};
pub use pool::WorkerPool;
