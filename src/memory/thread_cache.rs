//! A size-class allocator that many threads can use at once.
//!
//! `SharedSizeClasses` is the central part: one free list per size class,
//! each behind its own `Mutex`, and a lock-free bump pointer that hands out
//! 64 KiB slabs. Used directly, every allocation and free takes a lock.
//!
//! `ThreadCache` sits in front of it, one per thread. Each thread keeps a
//! small private free list per class and only goes to the central lists in
//! batches: it takes `REFILL` blocks at once when it runs dry, and gives half
//! back when it holds more than `MAX_LOCAL`. Most operations touch no lock.
//!
//! A block freed on another thread simply joins that thread's cache. Blocks of
//! the same class are interchangeable, so this is safe.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::marker::PhantomData;
use std::ptr::NonNull;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use crate::memory::allocator::RawAllocator;
use crate::memory::arena::os;
use crate::memory::size_class::{FreeBlock, NUM_CLASSES, SLAB_SIZE, class_index, class_size};

/// Blocks a thread cache takes from the central list when it runs dry.
pub const REFILL: usize = 32;
/// Blocks a thread cache may hold per class before giving half back.
pub const MAX_LOCAL: usize = 64;

/// Keeps each value on its own 64-byte cache line, so two cores locking
/// neighbouring mutexes don't keep stealing the same line (false sharing).
#[repr(align(64))]
struct CachePadded<T>(T);

/// A chain of free blocks.
#[derive(Default)]
struct FreeList {
    head: Option<NonNull<FreeBlock>>,
    len: usize,
}

// SAFETY: a FreeList only holds pointers to free blocks nobody else uses. It
// is only reached through a Mutex or by the one thread that owns a cache.
unsafe impl Send for FreeList {}

impl FreeList {
    fn push(&mut self, block: NonNull<FreeBlock>) {
        // SAFETY: `block` is free and at least 16 bytes, so it can hold the link.
        unsafe { block.as_ptr().write(FreeBlock { next: self.head }) };
        self.head = Some(block);
        self.len += 1;
    }

    fn pop(&mut self) -> Option<NonNull<FreeBlock>> {
        let head = self.head?;
        // SAFETY: every block on the list holds a valid link.
        self.head = unsafe { head.as_ref().next };
        self.len -= 1;
        Some(head)
    }

    /// Detaches the first `n` blocks (or all, if fewer) as a separate list.
    fn split_off_front(&mut self, n: usize) -> FreeList {
        let n = n.min(self.len);
        if n == 0 {
            return FreeList::default();
        }
        let first = self.head;
        let mut last = first.unwrap();
        for _ in 1..n {
            // SAFETY: the list has at least `n` valid blocks.
            last = unsafe { last.as_ref().next.unwrap() };
        }
        // SAFETY: `last` is a valid block of this list; we cut the chain after it.
        unsafe {
            self.head = last.as_ref().next;
            (*last.as_ptr()).next = None;
        }
        self.len -= n;
        FreeList {
            head: first,
            len: n,
        }
    }

    /// Puts all of `other` in front of this list.
    fn prepend(&mut self, mut other: FreeList) {
        if other.len == 0 {
            return;
        }
        let mut last = other.head.unwrap();
        // SAFETY: walking a valid chain of `other.len` blocks.
        unsafe {
            while let Some(next) = last.as_ref().next {
                last = next;
            }
            (*last.as_ptr()).next = self.head;
        }
        self.head = other.head.take();
        self.len += other.len;
    }
}

pub struct SharedSizeClasses {
    base: NonNull<u8>,
    capacity: usize,
    /// Offset of the next unused slab. Advanced with an atomic add, no lock.
    next_slab: AtomicUsize,
    classes: [CachePadded<Mutex<FreeList>>; NUM_CLASSES],
    locks_taken: AtomicU64,
}

// SAFETY: the mapping is owned by this value and freed in Drop. All shared
// mutable state is behind Mutexes or atomics.
unsafe impl Send for SharedSizeClasses {}
unsafe impl Sync for SharedSizeClasses {}

impl SharedSizeClasses {
    /// Reserves `reserve` bytes of address space for slabs.
    pub fn new(reserve: usize) -> Self {
        SharedSizeClasses {
            base: os::map(reserve),
            capacity: reserve,
            next_slab: AtomicUsize::new(0),
            classes: std::array::from_fn(|_| CachePadded(Mutex::new(FreeList::default()))),
            locks_taken: AtomicU64::new(0),
        }
    }

    /// A private cache for the calling thread. Dropping it gives its blocks back.
    pub fn thread_cache(&self) -> ThreadCache<'_> {
        ThreadCache {
            shared: self,
            lists: Default::default(),
            _not_send: PhantomData,
        }
    }

    /// Slabs handed out so far.
    pub fn slabs(&self) -> usize {
        self.next_slab.load(Ordering::Relaxed).min(self.capacity) / SLAB_SIZE
    }

    /// How many times a central lock was taken.
    pub fn locks_taken(&self) -> u64 {
        self.locks_taken.load(Ordering::Relaxed)
    }

    /// Blocks sitting on the central free lists right now.
    pub fn central_free_blocks(&self) -> usize {
        self.classes.iter().map(|c| c.0.lock().unwrap().len).sum()
    }

    fn lock(&self, class: usize) -> std::sync::MutexGuard<'_, FreeList> {
        self.locks_taken.fetch_add(1, Ordering::Relaxed);
        self.classes[class].0.lock().unwrap()
    }

    /// A fresh slab split into blocks of `class`, or `None` if the reserve is
    /// used up. Many threads can call this at once: each gets its own slab.
    fn new_slab(&self, class: usize) -> Option<FreeList> {
        let offset = self.next_slab.fetch_add(SLAB_SIZE, Ordering::Relaxed);
        if offset + SLAB_SIZE > self.capacity {
            return None;
        }
        let size = class_size(class);
        let mut list = FreeList::default();
        for k in (0..SLAB_SIZE / size).rev() {
            // SAFETY: inside this thread's own fresh slab; every block is
            // aligned because the base is page-aligned and `size` divides 4096.
            list.push(unsafe {
                NonNull::new_unchecked(self.base.as_ptr().add(offset + k * size).cast())
            });
        }
        Some(list)
    }

    /// Up to `n` free blocks of `class` (at least one), or `None` if out of memory.
    fn take(&self, class: usize, n: usize) -> Option<FreeList> {
        {
            let mut central = self.lock(class);
            if central.len > 0 {
                return Some(central.split_off_front(n));
            }
        }
        // Central list empty: cut a new slab outside the lock, keep `n`
        // blocks and put the rest on the central list.
        let mut slab = self.new_slab(class)?;
        let batch = slab.split_off_front(n);
        self.lock(class).prepend(slab);
        Some(batch)
    }

    fn give(&self, class: usize, list: FreeList) {
        self.lock(class).prepend(list);
    }
}

impl Drop for SharedSizeClasses {
    fn drop(&mut self) {
        os::unmap(self.base, self.capacity);
    }
}

/// Used directly, the shared allocator takes a lock on every operation.
impl RawAllocator for SharedSizeClasses {
    fn name(&self) -> &'static str {
        "central, locked"
    }

    fn allocate(&self, layout: Layout) -> Option<NonNull<u8>> {
        match class_index(layout) {
            // SAFETY: large layouts have a non-zero size.
            None => NonNull::new(unsafe { System.alloc(layout) }),
            Some(class) => self.take(class, 1)?.pop().map(NonNull::cast),
        }
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        match class_index(layout) {
            // SAFETY: large blocks came from System with this layout.
            None => unsafe { System.dealloc(ptr.as_ptr(), layout) },
            Some(class) => {
                let mut list = FreeList::default();
                list.push(ptr.cast());
                self.give(class, list);
            }
        }
    }
}

/// One thread's private free lists in front of a `SharedSizeClasses`.
/// Not `Send`: it must stay on the thread that created it.
pub struct ThreadCache<'a> {
    shared: &'a SharedSizeClasses,
    lists: [Cell<FreeList>; NUM_CLASSES],
    _not_send: PhantomData<*mut ()>,
}

impl ThreadCache<'_> {
    /// Blocks held privately by this cache right now.
    pub fn cached_blocks(&self) -> usize {
        self.lists
            .iter()
            .map(|cell| {
                let list = cell.take();
                let len = list.len;
                cell.set(list);
                len
            })
            .sum()
    }
}

impl RawAllocator for ThreadCache<'_> {
    fn name(&self) -> &'static str {
        "thread caches"
    }

    fn allocate(&self, layout: Layout) -> Option<NonNull<u8>> {
        let Some(class) = class_index(layout) else {
            // SAFETY: large layouts have a non-zero size.
            return NonNull::new(unsafe { System.alloc(layout) });
        };
        let mut local = self.lists[class].take();
        if local.len == 0 {
            local = match self.shared.take(class, REFILL) {
                Some(batch) => batch,
                None => {
                    self.lists[class].set(local);
                    return None;
                }
            };
        }
        let block = local.pop();
        self.lists[class].set(local);
        block.map(NonNull::cast)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        let Some(class) = class_index(layout) else {
            // SAFETY: large blocks came from System with this layout.
            unsafe { System.dealloc(ptr.as_ptr(), layout) };
            return;
        };
        let mut local = self.lists[class].take();
        local.push(ptr.cast());
        if local.len > MAX_LOCAL {
            let extra = local.split_off_front(MAX_LOCAL / 2);
            self.shared.give(class, extra);
        }
        self.lists[class].set(local);
    }
}

impl Drop for ThreadCache<'_> {
    fn drop(&mut self) {
        for (class, cell) in self.lists.iter().enumerate() {
            let list = cell.take();
            if list.len > 0 {
                self.shared.give(class, list);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn layout(size: usize) -> Layout {
        Layout::from_size_align(size, 8).unwrap()
    }

    #[test]
    fn split_and_prepend_keep_counts_right() {
        let shared = SharedSizeClasses::new(1 << 20);
        let mut slab = shared.new_slab(0).unwrap();
        let total = slab.len;
        let front = slab.split_off_front(10);
        assert_eq!((front.len, slab.len), (10, total - 10));
        slab.prepend(front);
        assert_eq!(slab.len, total);
        let mut count = 0;
        while slab.pop().is_some() {
            count += 1;
        }
        assert_eq!(count, total);
    }

    #[test]
    fn a_cache_refills_in_batches() {
        let shared = SharedSizeClasses::new(1 << 20);
        let cache = shared.thread_cache();
        cache.allocate(layout(32)).unwrap();
        assert_eq!(cache.cached_blocks(), REFILL - 1);
        // One lock to find the central list empty, one to store the rest of the slab.
        assert_eq!(shared.locks_taken(), 2);
    }

    #[test]
    fn a_full_cache_gives_half_back() {
        let shared = SharedSizeClasses::new(1 << 20);
        let cache = shared.thread_cache();
        let blocks: Vec<_> = (0..MAX_LOCAL + REFILL)
            .map(|_| cache.allocate(layout(32)).unwrap())
            .collect();
        for b in blocks {
            unsafe { cache.deallocate(b, layout(32)) };
        }
        assert!(cache.cached_blocks() <= MAX_LOCAL);
    }

    #[test]
    fn dropping_a_cache_returns_its_blocks() {
        let shared = SharedSizeClasses::new(1 << 20);
        let before = {
            let cache = shared.thread_cache();
            let p = cache.allocate(layout(64)).unwrap();
            unsafe { cache.deallocate(p, layout(64)) };
            cache.cached_blocks()
        };
        assert_eq!(before, REFILL);
        assert_eq!(shared.central_free_blocks(), SLAB_SIZE / 64);
    }
}
