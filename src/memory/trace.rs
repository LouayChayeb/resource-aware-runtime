//! Reproducible allocation traces: the same seed always gives the same list
//! of allocations and frees, so every allocator is measured on identical work.

use std::alloc::Layout;
use std::ptr::NonNull;
use std::time::{Duration, Instant};

use crate::memory::allocator::RawAllocator;

/// SplitMix64: a tiny, fast, well-tested pseudo-random generator. Not for
/// cryptography; fine for test data.
pub struct SplitMix64(u64);

impl SplitMix64 {
    pub fn new(seed: u64) -> Self {
        SplitMix64(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49EB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A number in `0..n`. Modulo bias is negligible for the small `n` used here.
    pub fn below(&mut self, n: u64) -> u64 {
        assert!(n > 0);
        self.next_u64() % n
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Alloc {
        id: usize,
        size: usize,
        align: usize,
    },
    Free {
        id: usize,
    },
}

pub struct Trace {
    pub ops: Vec<Op>,
    /// Number of `Alloc` ops (ids run from 0 to this).
    pub allocations: usize,
    /// Sum of all allocation sizes.
    pub total_bytes: u64,
    /// Most bytes live at one moment.
    pub peak_live_bytes: u64,
}

impl Trace {
    /// `allocations` allocations mixed with frees. While allocating, each step
    /// frees a random live block with 40% probability. Everything still live
    /// at the end is freed in random order.
    ///
    /// Sizes: 80% small (8-256 B), 19% medium (257 B-4 KiB), 1% large
    /// (4-32 KiB). Alignment is mostly 8, sometimes 1 or 16.
    pub fn generate(seed: u64, allocations: usize) -> Self {
        let mut rng = SplitMix64::new(seed);
        let mut ops = Vec::with_capacity(allocations * 2);
        let mut live: Vec<(usize, usize)> = Vec::new();
        let (mut live_bytes, mut peak_live_bytes, mut total_bytes) = (0u64, 0u64, 0u64);
        let mut next_id = 0;

        let free_one = |rng: &mut SplitMix64, live: &mut Vec<(usize, usize)>, ops: &mut Vec<Op>| {
            let (id, size) = live.swap_remove(rng.below(live.len() as u64) as usize);
            ops.push(Op::Free { id });
            size as u64
        };

        while next_id < allocations {
            if !live.is_empty() && rng.below(100) < 40 {
                live_bytes -= free_one(&mut rng, &mut live, &mut ops);
                continue;
            }
            let size = match rng.below(100) {
                0..80 => 8 + rng.below(249),
                80..99 => 257 + rng.below(3840),
                _ => 4097 + rng.below(28_672),
            } as usize;
            let align = [8, 8, 8, 1, 16][rng.below(5) as usize];
            ops.push(Op::Alloc {
                id: next_id,
                size,
                align,
            });
            live.push((next_id, size));
            next_id += 1;
            live_bytes += size as u64;
            total_bytes += size as u64;
            peak_live_bytes = peak_live_bytes.max(live_bytes);
        }
        while !live.is_empty() {
            free_one(&mut rng, &mut live, &mut ops);
        }

        Trace {
            ops,
            allocations,
            total_bytes,
            peak_live_bytes,
        }
    }
}

fn pattern(id: usize) -> u8 {
    (id.wrapping_mul(31) ^ 0xA5) as u8
}

/// Runs `trace` against `allocator` and times it. Each new block gets one
/// byte written, as real code would. With `verify`, every block is filled with
/// a pattern and checked when freed, which catches overlapping blocks and
/// misaligned pointers (slow; for tests).
pub fn replay(
    trace: &Trace,
    allocator: &dyn RawAllocator,
    verify: bool,
) -> Result<Duration, String> {
    let mut slots: Vec<Option<(NonNull<u8>, Layout)>> = vec![None; trace.allocations];
    let start = Instant::now();
    for op in &trace.ops {
        match *op {
            Op::Alloc { id, size, align } => {
                let layout = Layout::from_size_align(size, align).unwrap();
                let ptr = allocator.allocate(layout).ok_or_else(|| {
                    format!("{}: out of memory at allocation {id}", allocator.name())
                })?;
                if !(ptr.as_ptr() as usize).is_multiple_of(align) {
                    return Err(format!("{}: allocation {id} misaligned", allocator.name()));
                }
                // SAFETY: `ptr` points to at least `size` (> 0) writable bytes.
                unsafe {
                    if verify {
                        ptr.as_ptr().write_bytes(pattern(id), size);
                    } else {
                        ptr.as_ptr().write(pattern(id));
                    }
                }
                slots[id] = Some((ptr, layout));
            }
            Op::Free { id } => {
                let (ptr, layout) = slots[id].take().expect("trace frees a live block");
                if verify {
                    // SAFETY: the block is still live and was fully written.
                    let bytes = unsafe { std::slice::from_raw_parts(ptr.as_ptr(), layout.size()) };
                    if bytes.iter().any(|&b| b != pattern(id)) {
                        return Err(format!(
                            "{}: allocation {id} was overwritten (blocks overlap)",
                            allocator.name()
                        ));
                    }
                }
                // SAFETY: allocated above by this allocator with `layout`.
                unsafe { allocator.deallocate(ptr, layout) };
            }
        }
    }
    Ok(start.elapsed())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_seed_same_trace_different_seed_different_trace() {
        let a = Trace::generate(7, 1000);
        let b = Trace::generate(7, 1000);
        let c = Trace::generate(8, 1000);
        assert_eq!(a.ops, b.ops);
        assert_ne!(a.ops, c.ops);
    }

    #[test]
    fn every_allocation_is_freed_exactly_once() {
        let t = Trace::generate(1, 5000);
        let mut state = vec![0u8; t.allocations];
        for op in &t.ops {
            match *op {
                Op::Alloc { id, .. } => state[id] += 1,
                Op::Free { id } => state[id] += 1,
            }
        }
        assert!(state.iter().all(|&n| n == 2));
    }
}
