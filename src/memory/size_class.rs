//! A size-class allocator (segregated free lists).
//!
//! Small requests are rounded up to a power of two between 16 B and 4 KiB.
//! Each size class has its own free list. Freed blocks go back on their
//! class's list, and the next request of that class reuses them (newest
//! first). When a list is empty, a 64 KiB slab is cut from a reserved arena
//! and split into blocks of that class. Requests above 4 KiB go straight to
//! the system allocator.
//!
//! The free list costs no extra memory: a free block stores the pointer to
//! the next free block inside itself ("intrusive" list).
//!
//! Single-threaded on purpose: the type is neither `Send` nor `Sync`. Sharing
//! it between threads needs locks or per-thread caches, which is a later step.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::ptr::NonNull;

use crate::memory::allocator::RawAllocator;
use crate::memory::arena::Arena;

pub const MIN_CLASS: usize = 16;
pub const MAX_CLASS: usize = 4096;
pub const SLAB_SIZE: usize = 64 * 1024;
pub(crate) const NUM_CLASSES: usize =
    (MAX_CLASS.trailing_zeros() - MIN_CLASS.trailing_zeros() + 1) as usize;

/// Index of the size class that serves `layout`, or `None` if it is too big
/// and goes to the system allocator. The class is at least as large as the
/// alignment, so every block is aligned for its layout.
pub fn class_index(layout: Layout) -> Option<usize> {
    let size = layout
        .size()
        .max(layout.align())
        .max(MIN_CLASS)
        .next_power_of_two();
    (size <= MAX_CLASS).then(|| (size.trailing_zeros() - MIN_CLASS.trailing_zeros()) as usize)
}

pub fn class_size(index: usize) -> usize {
    MIN_CLASS << index
}

/// What a block on a free list holds.
pub(crate) struct FreeBlock {
    pub(crate) next: Option<NonNull<FreeBlock>>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SizeClassStats {
    /// 64 KiB slabs cut from the arena so far. Slabs are never returned.
    pub slabs: usize,
    /// Large blocks (above 4 KiB) currently held from the system allocator.
    pub large_live: usize,
    /// Over all small allocations: bytes asked for...
    pub small_requested: u64,
    /// ...and bytes actually handed out after rounding up to the class size.
    pub small_handed_out: u64,
}

impl SizeClassStats {
    /// Memory held in slabs.
    pub fn slab_bytes(&self) -> u64 {
        (self.slabs * SLAB_SIZE) as u64
    }

    /// Share of handed-out small memory lost to rounding up (0.0 to 1.0).
    pub fn internal_fragmentation(&self) -> f64 {
        if self.small_handed_out == 0 {
            0.0
        } else {
            1.0 - self.small_requested as f64 / self.small_handed_out as f64
        }
    }
}

pub struct SizeClassAllocator {
    slabs: Arena,
    free: [Cell<Option<NonNull<FreeBlock>>>; NUM_CLASSES],
    stats: Cell<SizeClassStats>,
}

impl SizeClassAllocator {
    /// `reserve` bytes of address space for slabs. It costs no RAM until used.
    pub fn new(reserve: usize) -> Self {
        SizeClassAllocator {
            slabs: Arena::new(reserve),
            free: Default::default(),
            stats: Cell::default(),
        }
    }

    pub fn stats(&self) -> SizeClassStats {
        self.stats.get()
    }

    fn update(&self, f: impl FnOnce(&mut SizeClassStats)) {
        let mut stats = self.stats.get();
        f(&mut stats);
        self.stats.set(stats);
    }

    /// Cuts a new slab into blocks of class `index` and puts them all on the
    /// free list. `None` if the slab reserve is used up.
    fn refill(&self, index: usize) -> Option<()> {
        let slab = self
            .slabs
            .try_alloc_layout(Layout::from_size_align(SLAB_SIZE, 4096).unwrap())?;
        let size = class_size(index);
        // Push in reverse so the lowest address is handed out first.
        for k in (0..SLAB_SIZE / size).rev() {
            // SAFETY: `k * size` is inside the fresh slab. The slab is
            // 4096-aligned and `size` divides 4096, so every block is aligned
            // for `FreeBlock` (8 bytes, smaller than the 16-byte minimum).
            unsafe {
                let block = slab.as_ptr().add(k * size).cast::<FreeBlock>();
                block.write(FreeBlock {
                    next: self.free[index].get(),
                });
                self.free[index].set(Some(NonNull::new_unchecked(block)));
            }
        }
        self.update(|s| s.slabs += 1);
        Some(())
    }
}

impl RawAllocator for SizeClassAllocator {
    fn name(&self) -> &'static str {
        "size classes"
    }

    fn allocate(&self, layout: Layout) -> Option<NonNull<u8>> {
        let Some(index) = class_index(layout) else {
            // SAFETY: large layouts have a non-zero size.
            let ptr = NonNull::new(unsafe { System.alloc(layout) })?;
            self.update(|s| s.large_live += 1);
            return Some(ptr);
        };

        if self.free[index].get().is_none() {
            self.refill(index)?;
        }
        let head = self.free[index].get().expect("refill added blocks");
        // SAFETY: every pointer on a free list is a free block of this class
        // that we wrote a `FreeBlock` into.
        let next = unsafe { head.as_ref().next };
        self.free[index].set(next);

        self.update(|s| {
            s.small_requested += layout.size() as u64;
            s.small_handed_out += class_size(index) as u64;
        });
        Some(head.cast())
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        match class_index(layout) {
            None => {
                // SAFETY: large blocks came from `System.alloc` with `layout`.
                unsafe { System.dealloc(ptr.as_ptr(), layout) };
                self.update(|s| s.large_live -= 1);
            }
            Some(index) => {
                let block = ptr.cast::<FreeBlock>();
                // SAFETY: the caller hands back a block of this class that
                // nobody uses any more, so we may overwrite it with the link.
                unsafe {
                    block.as_ptr().write(FreeBlock {
                        next: self.free[index].get(),
                    })
                };
                self.free[index].set(Some(block));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn layout(size: usize, align: usize) -> Layout {
        Layout::from_size_align(size, align).unwrap()
    }

    #[test]
    fn sizes_round_up_to_the_next_class() {
        assert_eq!(class_index(layout(1, 1)).map(class_size), Some(16));
        assert_eq!(class_index(layout(16, 8)).map(class_size), Some(16));
        assert_eq!(class_index(layout(17, 8)).map(class_size), Some(32));
        assert_eq!(class_index(layout(4096, 8)).map(class_size), Some(4096));
        assert_eq!(class_index(layout(4097, 8)), None);
    }

    #[test]
    fn a_large_alignment_picks_a_larger_class() {
        assert_eq!(class_index(layout(8, 64)).map(class_size), Some(64));
        let a = SizeClassAllocator::new(1 << 20);
        let p = a.allocate(layout(8, 64)).unwrap();
        assert_eq!(p.as_ptr() as usize % 64, 0);
    }

    #[test]
    fn a_freed_block_is_reused_first() {
        let a = SizeClassAllocator::new(1 << 20);
        let l = layout(24, 8);
        let first = a.allocate(l).unwrap();
        let second = a.allocate(l).unwrap();
        unsafe { a.deallocate(first, l) };
        assert_eq!(a.allocate(l).unwrap(), first);
        assert_ne!(first, second);
    }

    #[test]
    fn one_slab_serves_many_blocks() {
        let a = SizeClassAllocator::new(1 << 20);
        for _ in 0..SLAB_SIZE / 64 {
            a.allocate(layout(64, 8)).unwrap();
        }
        assert_eq!(a.stats().slabs, 1);
        a.allocate(layout(64, 8)).unwrap();
        assert_eq!(a.stats().slabs, 2);
    }

    #[test]
    fn running_out_of_reserve_returns_none() {
        let a = SizeClassAllocator::new(SLAB_SIZE);
        for _ in 0..SLAB_SIZE / 4096 {
            assert!(a.allocate(layout(4096, 8)).is_some());
        }
        assert!(a.allocate(layout(4096, 8)).is_none());
    }

    #[test]
    fn large_blocks_go_to_the_system_allocator() {
        let a = SizeClassAllocator::new(1 << 20);
        let l = layout(10_000, 8);
        let p = a.allocate(l).unwrap();
        assert_eq!((a.stats().large_live, a.stats().slabs), (1, 0));
        unsafe { a.deallocate(p, l) };
        assert_eq!(a.stats().large_live, 0);
    }

    #[test]
    fn fragmentation_is_the_rounding_loss() {
        let a = SizeClassAllocator::new(1 << 20);
        a.allocate(layout(17, 1)).unwrap(); // 17 of 32 used
        let f = a.stats().internal_fragmentation();
        assert!((f - 15.0 / 32.0).abs() < 1e-9, "{f}");
    }
}
