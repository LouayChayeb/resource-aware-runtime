//! Size classes with one free list *per slab*, so empty slabs can be given
//! back to the OS or reused by another size class.
//!
//! The plain `SizeClassAllocator` keeps one free list per size class, with
//! blocks from every slab mixed together. It can never tell that a slab has
//! become completely free, so memory only ever grows: allocate 200 MB, free
//! it all, and the process still holds 200 MB.
//!
//! Here each 64 KiB slab belongs to one size class at a time and has:
//! - its own free list of blocks freed back into it,
//! - a bump index for blocks never handed out yet (so a slab is carved
//!   lazily, not all at once),
//! - a count of live blocks.
//!
//! A slab whose live count drops to zero is empty. A few empty slabs are kept
//! ready ("hot") so a program that frees and re-allocates in a loop doesn't
//! pay for releasing and re-touching memory each time. Beyond that, empty
//! slabs are released with `madvise(MADV_DONTNEED)`: the address range stays
//! reserved but the RAM goes back to the OS. Either way, an empty slab can
//! next serve *any* size class. This is the design behind allocators such as
//! mimalloc ("free list sharding").
//!
//! Single-threaded, like `SizeClassAllocator`. Large requests (above 4 KiB)
//! go to the system allocator.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::RefCell;
use std::ptr::NonNull;

use crate::memory::allocator::RawAllocator;
use crate::memory::arena::os;
use crate::memory::size_class::{NUM_CLASSES, SLAB_SIZE, class_index, class_size};

/// Empty slabs kept resident before further empty slabs are released.
pub const HOT_EMPTY_SLABS: usize = 4;

/// What a free block stores: the next free block of the same slab.
struct FreeBlock {
    next: Option<NonNull<FreeBlock>>,
}

#[derive(Clone, Copy)]
struct Slab {
    /// Size class served right now; `None` while the slab is empty.
    class: Option<usize>,
    live: u32,
    /// Blocks handed out at least once; the rest were never touched.
    carved: u32,
    free: Option<NonNull<FreeBlock>>,
    /// Listed in its class's `partial` list (has room, not current).
    in_partial: bool,
}

impl Slab {
    const EMPTY: Slab = Slab {
        class: None,
        live: 0,
        carved: 0,
        free: None,
        in_partial: false,
    };

    fn capacity(class: usize) -> u32 {
        (SLAB_SIZE / class_size(class)) as u32
    }

    fn has_room(&self) -> bool {
        self.class
            .is_some_and(|c| self.free.is_some() || self.carved < Slab::capacity(c))
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PagedStats {
    /// Slabs ever touched (taken from the reserve).
    pub slabs_touched: usize,
    /// Slabs serving a size class right now.
    pub slabs_in_use: usize,
    /// Empty slabs kept resident for reuse.
    pub hot_empty: usize,
    /// Empty slabs whose memory was given back to the OS.
    pub released: usize,
    /// Times an empty slab was reused, possibly for a different class.
    pub slab_reuses: u64,
}

struct State {
    slabs: Vec<Slab>,
    /// The slab each class allocates from first.
    current: [Option<usize>; NUM_CLASSES],
    /// Other slabs of each class with room. May hold stale entries; they are
    /// checked when popped.
    partial: [Vec<usize>; NUM_CLASSES],
    hot_empty: Vec<usize>,
    released: Vec<usize>,
    slab_reuses: u64,
}

pub struct PagedSizeClasses {
    base: NonNull<u8>,
    max_slabs: usize,
    state: RefCell<State>,
}

impl PagedSizeClasses {
    /// Reserves `reserve` bytes of address space (no RAM until used).
    pub fn new(reserve: usize) -> Self {
        PagedSizeClasses {
            base: os::map(reserve),
            max_slabs: reserve / SLAB_SIZE,
            state: RefCell::new(State {
                slabs: Vec::new(),
                current: [None; NUM_CLASSES],
                partial: std::array::from_fn(|_| Vec::new()),
                hot_empty: Vec::new(),
                released: Vec::new(),
                slab_reuses: 0,
            }),
        }
    }

    pub fn stats(&self) -> PagedStats {
        let s = self.state.borrow();
        PagedStats {
            slabs_touched: s.slabs.len(),
            slabs_in_use: s.slabs.iter().filter(|slab| slab.class.is_some()).count(),
            hot_empty: s.hot_empty.len(),
            released: s.released.len(),
            slab_reuses: s.slab_reuses,
        }
    }

    fn slab_start(&self, index: usize) -> *mut u8 {
        // SAFETY: index < max_slabs, so this stays inside the reservation.
        unsafe { self.base.as_ptr().add(index * SLAB_SIZE) }
    }

    fn slab_of(&self, ptr: NonNull<u8>) -> usize {
        (ptr.as_ptr() as usize - self.base.as_ptr() as usize) / SLAB_SIZE
    }

    /// A slab with room for `class`: current, a partial one, an empty one
    /// (hot first, then released), or a never-used one.
    fn slab_with_room(&self, s: &mut State, class: usize) -> Option<usize> {
        if let Some(i) = s.current[class]
            && s.slabs[i].has_room()
        {
            return Some(i);
        }
        while let Some(i) = s.partial[class].pop() {
            let slab = &mut s.slabs[i];
            if slab.in_partial && slab.class == Some(class) {
                slab.in_partial = false;
                if slab.has_room() {
                    s.current[class] = Some(i);
                    return Some(i);
                }
            }
        }
        let i = if let Some(i) = s.hot_empty.pop().or_else(|| s.released.pop()) {
            s.slab_reuses += 1;
            i
        } else if s.slabs.len() < self.max_slabs {
            s.slabs.push(Slab::EMPTY);
            s.slabs.len() - 1
        } else {
            return None;
        };
        s.slabs[i] = Slab {
            class: Some(class),
            ..Slab::EMPTY
        };
        s.current[class] = Some(i);
        Some(i)
    }
}

impl RawAllocator for PagedSizeClasses {
    fn name(&self) -> &'static str {
        "paged size classes"
    }

    fn allocate(&self, layout: Layout) -> Option<NonNull<u8>> {
        let Some(class) = class_index(layout) else {
            // SAFETY: large layouts have a non-zero size.
            return NonNull::new(unsafe { System.alloc(layout) });
        };
        let mut s = self.state.borrow_mut();
        let i = self.slab_with_room(&mut s, class)?;
        let start = self.slab_start(i);
        let slab = &mut s.slabs[i];
        let block = match slab.free {
            Some(block) => {
                // SAFETY: blocks on a slab's free list hold a valid link.
                slab.free = unsafe { block.as_ref().next };
                block.cast()
            }
            None => {
                // SAFETY: carved < capacity (has_room), so the block lies
                // inside the slab; the slab start is 64 KiB-aligned and the
                // class size divides 64 KiB, so it is aligned too.
                let p = unsafe { start.add(slab.carved as usize * class_size(class)) };
                slab.carved += 1;
                // SAFETY: inside our own mapping, never null.
                unsafe { NonNull::new_unchecked(p) }
            }
        };
        slab.live += 1;
        Some(block)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        let Some(class) = class_index(layout) else {
            // SAFETY: large blocks came from System with this layout.
            unsafe { System.dealloc(ptr.as_ptr(), layout) };
            return;
        };
        let mut s = self.state.borrow_mut();
        let i = self.slab_of(ptr);
        let slab = &mut s.slabs[i];
        debug_assert_eq!(slab.class, Some(class), "freed with a different layout");
        let block = ptr.cast::<FreeBlock>();
        // SAFETY: the caller returns a block nobody uses any more.
        unsafe { block.as_ptr().write(FreeBlock { next: slab.free }) };
        slab.free = Some(block);
        slab.live -= 1;

        if slab.live == 0 {
            // Empty: detach from its class and keep it hot or release it.
            *slab = Slab::EMPTY;
            if s.current[class] == Some(i) {
                s.current[class] = None;
            }
            if s.hot_empty.len() < HOT_EMPTY_SLABS {
                s.hot_empty.push(i);
            } else {
                os::release(NonNull::new(self.slab_start(i)).unwrap(), SLAB_SIZE);
                s.released.push(i);
            }
        } else if !slab.in_partial && s.current[class] != Some(i) {
            // It has room again: let the class find it.
            s.slabs[i].in_partial = true;
            s.partial[class].push(i);
        }
    }
}

impl Drop for PagedSizeClasses {
    fn drop(&mut self) {
        os::unmap(self.base, self.max_slabs * SLAB_SIZE);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn layout(size: usize) -> Layout {
        Layout::from_size_align(size, 8).unwrap()
    }

    #[test]
    fn a_slab_is_carved_lazily_and_counted() {
        let a = PagedSizeClasses::new(1 << 24);
        let p = a.allocate(layout(64)).unwrap();
        let q = a.allocate(layout(64)).unwrap();
        assert_eq!(q.as_ptr() as usize - p.as_ptr() as usize, 64);
        assert_eq!(a.stats().slabs_in_use, 1);
    }

    #[test]
    fn an_empty_slab_serves_another_class() {
        let a = PagedSizeClasses::new(1 << 24);
        let blocks: Vec<_> = (0..10).map(|_| a.allocate(layout(32)).unwrap()).collect();
        let slab_start = blocks[0].as_ptr() as usize;
        for b in blocks {
            unsafe { a.deallocate(b, layout(32)) };
        }
        assert_eq!(a.stats().hot_empty, 1);
        // A different class now gets the same slab.
        let other = a.allocate(layout(1024)).unwrap();
        assert_eq!(other.as_ptr() as usize, slab_start);
        assert_eq!(a.stats().slab_reuses, 1);
    }

    #[test]
    fn empty_slabs_beyond_the_hot_ones_are_released() {
        let a = PagedSizeClasses::new(1 << 26);
        let per_slab = SLAB_SIZE / 4096;
        let slabs = HOT_EMPTY_SLABS + 3;
        let blocks: Vec<_> = (0..per_slab * slabs)
            .map(|_| a.allocate(layout(4096)).unwrap())
            .collect();
        assert_eq!(a.stats().slabs_in_use, slabs);
        for b in blocks {
            unsafe { a.deallocate(b, layout(4096)) };
        }
        let s = a.stats();
        assert_eq!(
            (s.slabs_in_use, s.hot_empty, s.released),
            (0, HOT_EMPTY_SLABS, 3)
        );
    }

    #[test]
    fn a_partly_freed_slab_is_found_again() {
        let a = PagedSizeClasses::new(1 << 24);
        let per_slab = SLAB_SIZE / 512;
        // Fill two slabs, free one block in the first, then allocate: the
        // freed block (first slab) is reused before a third slab is taken.
        let blocks: Vec<_> = (0..per_slab * 2)
            .map(|_| a.allocate(layout(512)).unwrap())
            .collect();
        unsafe { a.deallocate(blocks[3], layout(512)) };
        assert_eq!(a.allocate(layout(512)).unwrap(), blocks[3]);
        assert_eq!(a.stats().slabs_touched, 2);
    }
}
