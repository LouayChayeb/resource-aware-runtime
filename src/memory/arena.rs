//! A bump allocator ("arena") backed by memory mapped straight from the OS.
//!
//! Allocating moves one offset forward. Individual frees don't exist: the
//! whole arena is emptied at once with `reset`. Nothing stored in an arena is
//! ever dropped, which is why the typed methods only accept `Copy` types.
//!
//! Safety comes from lifetimes: every reference returned by the arena borrows
//! it (`&self`), and `reset` needs `&mut self`, so the compiler refuses to
//! reset while any of those references is still in use.

use std::alloc::Layout;
use std::cell::{Cell, RefCell};
use std::ptr::NonNull;

/// Size of each worker's scratch arena. This is reserved address space, not
/// RAM: the OS only provides a physical page the first time it is touched.
pub const SCRATCH_CAPACITY: usize = 256 << 20;

pub struct Arena {
    base: NonNull<u8>,
    capacity: usize,
    used: Cell<usize>,
    peak: Cell<usize>,
}

// SAFETY: the arena owns its mapping exclusively, so moving it to another
// thread is fine. It is not `Sync`: the `Cell`s make shared use from two
// threads at once a data race, and the compiler enforces that.
unsafe impl Send for Arena {}

impl Arena {
    /// Reserves `capacity` bytes of address space. Panics if the OS refuses.
    pub fn new(capacity: usize) -> Self {
        assert!(capacity > 0, "arena capacity must be greater than zero");
        Arena {
            base: os::map(capacity),
            capacity,
            used: Cell::new(0),
            peak: Cell::new(0),
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Bytes handed out since the last reset, including alignment padding.
    pub fn used(&self) -> usize {
        self.used.get()
    }

    /// Highest `used` since the last reset.
    pub fn peak(&self) -> usize {
        self.peak.get()
    }

    /// Room for `layout`, or `None` if the arena is full.
    pub fn try_alloc_layout(&self, layout: Layout) -> Option<NonNull<u8>> {
        let base = self.base.as_ptr() as usize;
        let start = base.checked_add(self.used.get())?;
        let aligned = start.checked_next_multiple_of(layout.align())?;
        let end = aligned.checked_add(layout.size())?;
        if end > base + self.capacity {
            return None;
        }
        let used = end - base;
        self.used.set(used);
        self.peak.set(self.peak.get().max(used));
        // SAFETY: `aligned - base` is within the mapping (checked above), so
        // the result stays inside the same allocation as `base`.
        Some(unsafe { NonNull::new_unchecked(self.base.as_ptr().add(aligned - base)) })
    }

    /// Stores `value` in the arena. Panics if the arena is full.
    #[allow(clippy::mut_from_ref)] // each call returns a fresh, disjoint region
    pub fn alloc<T: Copy>(&self, value: T) -> &mut T {
        let ptr = self.alloc_or_panic(Layout::new::<T>()).cast::<T>();
        // SAFETY: the region is fresh, correctly sized and aligned for `T`, and
        // lives until `reset`, which the borrow on `self` prevents.
        unsafe {
            ptr.as_ptr().write(value);
            &mut *ptr.as_ptr()
        }
    }

    /// A slice of `len` copies of `value`. Panics if the arena is full.
    #[allow(clippy::mut_from_ref)]
    pub fn alloc_slice_fill<T: Copy>(&self, len: usize, value: T) -> &mut [T] {
        let layout = Layout::array::<T>(len).expect("slice too large");
        let ptr = self.alloc_or_panic(layout).cast::<T>();
        // SAFETY: as in `alloc`; every element is written before the slice is
        // created.
        unsafe {
            for i in 0..len {
                ptr.as_ptr().add(i).write(value);
            }
            std::slice::from_raw_parts_mut(ptr.as_ptr(), len)
        }
    }

    /// A copy of `src` inside the arena. Panics if the arena is full.
    #[allow(clippy::mut_from_ref)]
    pub fn alloc_slice_copy<T: Copy>(&self, src: &[T]) -> &mut [T] {
        let layout = Layout::for_value(src);
        let ptr = self.alloc_or_panic(layout).cast::<T>();
        // SAFETY: fresh region of exactly `src`'s size and alignment; source
        // and destination can't overlap.
        unsafe {
            std::ptr::copy_nonoverlapping(src.as_ptr(), ptr.as_ptr(), src.len());
            std::slice::from_raw_parts_mut(ptr.as_ptr(), src.len())
        }
    }

    /// A copy of `s` inside the arena. Panics if the arena is full.
    #[allow(clippy::mut_from_ref)]
    pub fn alloc_str(&self, s: &str) -> &mut str {
        let bytes = self.alloc_slice_copy(s.as_bytes());
        // SAFETY: the bytes were copied from a valid `str`.
        unsafe { std::str::from_utf8_unchecked_mut(bytes) }
    }

    /// Empties the arena. Its pages stay mapped and resident, so refilling it
    /// is fast. `&mut self` guarantees no reference into it is still alive.
    pub fn reset(&mut self) {
        self.used.set(0);
        self.peak.set(0);
    }

    /// Empties the arena and tells the OS it can take the physical pages back
    /// (`madvise(MADV_DONTNEED)`). The address range stays reserved.
    pub fn reset_and_release(&mut self) {
        self.reset();
        os::release(self.base, self.capacity);
    }

    fn alloc_or_panic(&self, layout: Layout) -> NonNull<u8> {
        self.try_alloc_layout(layout).unwrap_or_else(|| {
            panic!(
                "arena full: {} of {} bytes used, asked for {} more",
                self.used(),
                self.capacity,
                layout.size()
            )
        })
    }
}

impl Drop for Arena {
    fn drop(&mut self) {
        os::unmap(self.base, self.capacity);
    }
}

thread_local! {
    /// One scratch arena per thread, created on first use.
    static SCRATCH: RefCell<Option<Arena>> = const { RefCell::new(None) };
}

/// Runs `f` with this thread's scratch arena. On a pool worker, the arena is
/// emptied after every job, so it is for temporary data only. Nothing borrowed
/// from the arena can escape `f`.
pub fn scratch<R>(f: impl FnOnce(&Arena) -> R) -> R {
    SCRATCH.with(|cell| {
        if cell.borrow().is_none() {
            *cell.borrow_mut() = Some(Arena::new(SCRATCH_CAPACITY));
        }
        let arena = cell.borrow();
        f(arena.as_ref().unwrap())
    })
}

/// Empties this thread's scratch arena and returns its peak since the last
/// reset. Called by the pool after every job.
pub(crate) fn reset_scratch() -> u64 {
    SCRATCH
        .try_with(|cell| match cell.try_borrow_mut() {
            Ok(mut slot) => slot.as_mut().map_or(0, |arena| {
                let peak = arena.peak() as u64;
                arena.reset();
                peak
            }),
            Err(_) => 0,
        })
        .unwrap_or(0)
}

/// Where the arena's memory comes from: `mmap` on Linux, and the normal
/// allocator under Miri, which can't run `mmap`.
pub(crate) mod os {
    use std::ptr::NonNull;

    #[cfg(not(miri))]
    pub fn map(len: usize) -> NonNull<u8> {
        // SAFETY: an anonymous private mapping at an address the kernel picks
        // touches no existing memory. MAP_NORESERVE: don't count the whole
        // range against swap up front; pages are provided on first touch.
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE,
                -1,
                0,
            )
        };
        assert!(
            ptr != libc::MAP_FAILED,
            "mmap of {len} bytes failed: {}",
            std::io::Error::last_os_error()
        );
        NonNull::new(ptr.cast()).expect("mmap returned null")
    }

    #[cfg(not(miri))]
    pub fn unmap(ptr: NonNull<u8>, len: usize) {
        // SAFETY: `ptr`/`len` are exactly what `map` returned, and the arena
        // that owned them is being dropped.
        unsafe { libc::munmap(ptr.as_ptr().cast(), len) };
    }

    #[cfg(not(miri))]
    pub fn release(ptr: NonNull<u8>, len: usize) {
        // SAFETY: the range is our own private anonymous mapping and the arena
        // was just reset, so nothing reads the old contents. They read back as
        // zeros next time.
        unsafe { libc::madvise(ptr.as_ptr().cast(), len, libc::MADV_DONTNEED) };
    }

    #[cfg(miri)]
    fn layout(len: usize) -> std::alloc::Layout {
        std::alloc::Layout::from_size_align(len, 4096).unwrap()
    }

    #[cfg(miri)]
    pub fn map(len: usize) -> NonNull<u8> {
        // SAFETY: `layout` has a non-zero size (the arena checks capacity > 0).
        NonNull::new(unsafe { std::alloc::alloc_zeroed(layout(len)) }).expect("allocation failed")
    }

    #[cfg(miri)]
    pub fn unmap(ptr: NonNull<u8>, len: usize) {
        // SAFETY: allocated by `map` with the same layout.
        unsafe { std::alloc::dealloc(ptr.as_ptr(), layout(len)) };
    }

    #[cfg(miri)]
    pub fn release(_ptr: NonNull<u8>, _len: usize) {}
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_and_slices_round_trip() {
        let arena = Arena::new(4096);
        let a = arena.alloc(7u64);
        let s = arena.alloc_slice_fill(4, 1u32);
        let t = arena.alloc_str("hello");
        *a += 1;
        s[2] = 9;
        assert_eq!(*a, 8);
        assert_eq!(s, &[1, 1, 9, 1]);
        assert_eq!(t, "hello");
    }

    #[test]
    fn every_allocation_is_aligned() {
        let arena = Arena::new(1 << 16);
        arena.alloc(1u8);
        let x = arena.alloc(2u64) as *mut u64 as usize;
        assert_eq!(x % 8, 0);
        let page = arena
            .try_alloc_layout(Layout::from_size_align(10, 4096).unwrap())
            .unwrap();
        assert_eq!(page.as_ptr() as usize % 4096, 0);
    }

    #[test]
    fn a_full_arena_returns_none() {
        let arena = Arena::new(64);
        assert!(
            arena
                .try_alloc_layout(Layout::array::<u8>(64).unwrap())
                .is_some()
        );
        assert!(arena.try_alloc_layout(Layout::new::<u8>()).is_none());
        assert_eq!(arena.used(), 64);
    }

    #[test]
    fn reset_reuses_the_same_memory() {
        let mut arena = Arena::new(4096);
        let first = arena.alloc(1u64) as *mut u64;
        arena.alloc_slice_fill(100, 0u8);
        assert!(arena.peak() > 100);
        arena.reset();
        assert_eq!((arena.used(), arena.peak()), (0, 0));
        let again = arena.alloc(2u64) as *mut u64;
        assert_eq!(first, again);
    }

    #[test]
    fn released_memory_reads_back_as_zero() {
        let mut arena = Arena::new(1 << 20);
        arena.alloc_slice_fill(1000, 0xFFu8);
        arena.reset_and_release();
        let p = arena
            .try_alloc_layout(Layout::array::<u8>(1000).unwrap())
            .unwrap();
        // SAFETY: 1000 bytes of our own mapping, just handed out.
        let bytes = unsafe { std::slice::from_raw_parts(p.as_ptr(), 1000) };
        assert!(bytes.iter().all(|&b| b == 0));
    }

    #[test]
    fn nested_scratch_calls_share_the_arena() {
        let outer = scratch(|a| {
            a.alloc(1u64);
            scratch(|b| b.used())
        });
        assert!(outer >= 8);
    }
}
