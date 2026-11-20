//! Concurrency building blocks made from atomics:
//! - `CachePadded`: one value per cache line, against false sharing
//! - `ring`: a bounded queue many threads can push to and pop from without a lock

pub mod ring;

use std::ops::{Deref, DerefMut};

/// The atomics and cell the lock-free code uses. Normally the standard ones;
/// built with `RUSTFLAGS="--cfg rae_loom"`, loom's instrumented versions, which
/// let loom run a test under every possible thread interleaving and check
/// the memory-ordering rules (see `tests/loom_ring.rs`).
pub(crate) mod prim {
    #[cfg(rae_loom)]
    pub(crate) use loom::cell::UnsafeCell;
    #[cfg(rae_loom)]
    pub(crate) use loom::sync::atomic::AtomicUsize;
    #[cfg(not(rae_loom))]
    pub(crate) use std::sync::atomic::AtomicUsize;

    /// `std::cell::UnsafeCell` with loom's access API, so the same code
    /// compiles both ways. Loom records every access to check for races.
    #[cfg(not(rae_loom))]
    pub(crate) struct UnsafeCell<T>(std::cell::UnsafeCell<T>);

    #[cfg(not(rae_loom))]
    impl<T> UnsafeCell<T> {
        pub(crate) fn new(value: T) -> Self {
            UnsafeCell(std::cell::UnsafeCell::new(value))
        }

        pub(crate) fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R {
            f(self.0.get())
        }
    }
}

/// Puts a value on its own 64-byte cache line.
///
/// CPUs move memory between cores in 64-byte lines. If two cores keep writing
/// two *different* variables that happen to share a line, the line bounces
/// between them on every write, as if they were fighting over one variable.
/// That is false sharing. Aligning (and so padding) each value to 64 bytes
/// gives it a line of its own.
#[repr(align(64))]
#[derive(Debug, Default)]
pub struct CachePadded<T>(pub T);

impl<T> Deref for CachePadded<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> DerefMut for CachePadded<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn padded_values_take_a_whole_cache_line() {
        assert_eq!(std::mem::align_of::<CachePadded<u8>>(), 64);
        assert_eq!(std::mem::size_of::<CachePadded<u64>>(), 64);
        let pair = [CachePadded(1u64), CachePadded(2u64)];
        let a = &pair[0] as *const _ as usize;
        let b = &pair[1] as *const _ as usize;
        assert_eq!(b - a, 64);
    }
}
