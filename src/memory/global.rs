//! The thread-cached size-class allocator as the program's global allocator,
//! so every `Box`, `Vec` and `String` uses it. Turned on with the Cargo
//! feature `thread-cache-alloc`; without it, glibc's malloc is used.
//!
//! A global allocator has rules ordinary code doesn't:
//! - It must never allocate itself: that would call the allocator from inside
//!   the allocator. Setting up the shared part only maps memory and creates
//!   mutexes, and the per-thread part is a `const` thread-local, which needs
//!   no setup at all.
//! - The per-thread lists therefore have no destructor either (registering
//!   one can allocate inside glibc). Blocks cached by a thread that exits stay
//!   reserved: at most `MAX_LOCAL` per size class per thread. Thread pools
//!   reuse their threads, so this stays small in practice.
//! - It must not panic or unwind: on failure it returns null, and Rust then
//!   reports "memory allocation failed".
//!
//! Small requests (up to 4 KiB) use the size classes; larger ones go to
//! glibc, exactly like the `RawAllocator` versions.

use std::alloc::{GlobalAlloc, Layout, System};
use std::ptr::{self, NonNull};
use std::sync::OnceLock;

use crate::memory::size_class::{class_index, class_size};
use crate::memory::thread_cache::{LocalLists, SharedSizeClasses};

/// Address space reserved for slabs. Reserving costs no RAM (pages are only
/// provided when touched); it only caps how much small-block memory the
/// program can ever use.
const RESERVE: usize = 64 << 30;

fn shared() -> &'static SharedSizeClasses {
    static SHARED: OnceLock<SharedSizeClasses> = OnceLock::new();
    SHARED.get_or_init(|| SharedSizeClasses::new(RESERVE))
}

thread_local! {
    static LOCAL: LocalLists = const { LocalLists::new() };
}

/// Plug into `#[global_allocator]` (done in `lib.rs` when the feature is on).
pub struct ThreadCachedAlloc;

// SAFETY: small blocks come from size-class slabs: each block is at least as
// large and as aligned as its layout (`class_index` picks a class of at least
// `max(size, align)`), and a block is only handed out again after it was
// freed. Large layouts are forwarded unchanged to `System`.
unsafe impl GlobalAlloc for ThreadCachedAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        match class_index(layout) {
            Some(class) => {
                let shared = shared();
                LOCAL
                    .try_with(|local| local.allocate(shared, class))
                    .ok()
                    .flatten()
                    .map_or(ptr::null_mut(), NonNull::as_ptr)
            }
            // SAFETY: forwarded from the caller.
            None => unsafe { System.alloc(layout) },
        }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        match class_index(layout) {
            Some(class) => {
                let shared = shared();
                // SAFETY: GlobalAlloc never passes a null pointer to dealloc.
                let block = unsafe { NonNull::new_unchecked(ptr) };
                LOCAL.with(|local| local.deallocate(shared, class, block));
            }
            // SAFETY: large blocks came from System with this layout.
            None => unsafe { System.dealloc(ptr, layout) },
        }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if class_index(layout).is_none() {
            // SAFETY: forwarded; glibc can hand out fresh pages already zeroed.
            return unsafe { System.alloc_zeroed(layout) };
        }
        // SAFETY: as `alloc`.
        let ptr = unsafe { self.alloc(layout) };
        if !ptr.is_null() {
            // Size-class blocks are reused, so they hold old data.
            // SAFETY: the block has at least `layout.size()` writable bytes.
            unsafe { ptr.write_bytes(0, layout.size()) };
        }
        ptr
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: the caller guarantees `new_size` with this alignment is valid.
        let new_layout = unsafe { Layout::from_size_align_unchecked(new_size, layout.align()) };
        match (class_index(layout), class_index(new_layout)) {
            // Same size class: the block is already big enough, nothing to do.
            // A Vec growing from 20 to 30 bytes stays in its 32-byte block.
            (Some(old), Some(new)) if old == new => ptr,
            // Both large: glibc may grow the block in place.
            // SAFETY: forwarded from the caller.
            (None, None) => unsafe { System.realloc(ptr, layout, new_size) },
            // Moving between allocators or classes: allocate, copy, free.
            _ => {
                // SAFETY: as `alloc`.
                let new_ptr = unsafe { self.alloc(new_layout) };
                if !new_ptr.is_null() {
                    // SAFETY: both blocks are valid for the smaller size and
                    // are distinct allocations.
                    unsafe {
                        ptr::copy_nonoverlapping(ptr, new_ptr, layout.size().min(new_size));
                        self.dealloc(ptr, layout);
                    }
                }
                new_ptr
            }
        }
    }
}

/// How much of the global allocator's slab memory is in use: slabs cut so
/// far and blocks cached by the calling thread.
pub fn stats() -> (usize, usize) {
    let slabs = shared().slabs();
    let cached = LOCAL.with(LocalLists::cached_blocks);
    (slabs, cached)
}

/// The size of block a layout of `size` bytes gets (for small sizes).
pub fn block_size(size: usize) -> Option<usize> {
    class_index(Layout::from_size_align(size, 1).ok()?).map(class_size)
}

#[cfg(test)]
mod tests {
    use super::*;

    // These call the allocator directly, so they run whether or not the
    // feature makes it the global allocator.

    fn layout(size: usize) -> Layout {
        Layout::from_size_align(size, 8).unwrap()
    }

    #[test]
    fn a_freed_block_is_reused_by_the_same_thread() {
        let a = ThreadCachedAlloc;
        unsafe {
            let p = a.alloc(layout(40));
            a.dealloc(p, layout(40));
            assert_eq!(a.alloc(layout(40)), p);
        }
    }

    #[test]
    fn alloc_zeroed_clears_a_reused_block() {
        let a = ThreadCachedAlloc;
        unsafe {
            let p = a.alloc(layout(64));
            p.write_bytes(0xAB, 64);
            a.dealloc(p, layout(64));
            let z = a.alloc_zeroed(layout(64));
            assert_eq!(z, p, "expected the same block back");
            assert!(std::slice::from_raw_parts(z, 64).iter().all(|&b| b == 0));
        }
    }

    #[test]
    fn realloc_within_a_class_keeps_the_block() {
        let a = ThreadCachedAlloc;
        unsafe {
            let p = a.alloc(layout(20));
            assert_eq!(
                a.realloc(p, layout(20), 30),
                p,
                "20 and 30 are both 32-byte blocks"
            );
            p.write_bytes(7, 30);
            let q = a.realloc(p, layout(30), 100);
            assert_ne!(q, p, "100 bytes needs a 128-byte block");
            assert!(std::slice::from_raw_parts(q, 30).iter().all(|&b| b == 7));
            a.dealloc(q, layout(100));
        }
    }

    #[test]
    fn large_blocks_go_to_glibc_and_back() {
        let a = ThreadCachedAlloc;
        unsafe {
            let p = a.alloc(layout(10_000));
            p.write_bytes(1, 10_000);
            let q = a.realloc(p, layout(10_000), 50_000);
            assert!(
                std::slice::from_raw_parts(q, 10_000)
                    .iter()
                    .all(|&b| b == 1)
            );
            let r = a.realloc(q, layout(50_000), 100);
            assert!(std::slice::from_raw_parts(r, 100).iter().all(|&b| b == 1));
            a.dealloc(r, layout(100));
        }
    }

    #[test]
    fn block_sizes_round_up() {
        assert_eq!(block_size(1), Some(16));
        assert_eq!(block_size(100), Some(128));
        assert_eq!(block_size(5000), None);
    }
}
