//! Memory allocators, from simplest to most capable, all behind one trait:
//!
//! - `arena`: bump allocation from an mmap'd region, freed all at once
//! - `size_class`: free lists per size class, single-threaded
//! - `thread_cache`: size classes shared by many threads, with per-thread caches
//!
//! plus `trace`, which generates seeded allocation workloads to compare them.

pub mod allocator;
pub mod arena;
pub mod global;
pub mod paged;
pub mod size_class;
pub mod thread_cache;
pub mod trace;
