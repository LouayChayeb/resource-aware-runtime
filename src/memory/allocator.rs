//! One interface for every allocator, so they can be compared on identical
//! traces. Rust's own `Allocator` trait is still unstable, so this is a small
//! stand-in with the same shape.

use std::alloc::{GlobalAlloc, Layout, System};
use std::ptr::NonNull;

use crate::memory::arena::Arena;

pub trait RawAllocator {
    fn name(&self) -> &'static str;

    /// Memory for `layout` (non-zero size), or `None` if this allocator has
    /// run out.
    fn allocate(&self, layout: Layout) -> Option<NonNull<u8>>;

    /// # Safety
    /// `ptr` must come from `allocate` on this same allocator with this same
    /// `layout`, and must not have been deallocated already.
    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout);
}

/// The C library's `malloc`/`free` (glibc on Ubuntu), called directly so the
/// runtime's counting allocator stays out of the measurement.
pub struct SystemAllocator;

impl RawAllocator for SystemAllocator {
    fn name(&self) -> &'static str {
        "system (glibc)"
    }

    fn allocate(&self, layout: Layout) -> Option<NonNull<u8>> {
        debug_assert!(layout.size() > 0);
        // SAFETY: the trait requires a non-zero size.
        NonNull::new(unsafe { System.alloc(layout) })
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        // SAFETY: forwarded from the caller's contract.
        unsafe { System.dealloc(ptr.as_ptr(), layout) }
    }
}

/// A bump arena never frees single blocks: `deallocate` does nothing and the
/// memory comes back only when the whole arena is reset.
impl RawAllocator for Arena {
    fn name(&self) -> &'static str {
        "bump arena"
    }

    fn allocate(&self, layout: Layout) -> Option<NonNull<u8>> {
        self.try_alloc_layout(layout)
    }

    unsafe fn deallocate(&self, _ptr: NonNull<u8>, _layout: Layout) {}
}
