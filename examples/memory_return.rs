//! Does freed memory go back to the OS? Three allocators, same three phases:
//!
//! 1. allocate 1 million 64-byte blocks (64 MiB)
//! 2. free all of them
//! 3. allocate 50,000 1-KiB blocks (a different size class, ~49 MiB)
//!
//! RSS (memory the process really holds) is measured after each phase.
//!
//! Run with: cargo run --release --example memory_return

use std::alloc::Layout;
use std::ptr::NonNull;

use runtime::measure::stats::fmt_bytes;
use runtime::memory::paged::PagedSizeClasses;
use runtime::{RawAllocator, SizeClassAllocator, SystemAllocator};

fn rss() -> u64 {
    let statm = std::fs::read_to_string("/proc/self/statm").unwrap();
    let pages: u64 = statm.split_whitespace().nth(1).unwrap().parse().unwrap();
    pages * 4096
}

fn fill(a: &dyn RawAllocator, layout: Layout, n: usize, out: &mut Vec<NonNull<u8>>) {
    for _ in 0..n {
        let p = a.allocate(layout).expect("out of memory");
        // Touch it, as a real program would.
        unsafe { p.as_ptr().write_bytes(1, layout.size()) };
        out.push(p);
    }
}

fn run(a: &dyn RawAllocator) {
    let small = Layout::from_size_align(64, 8).unwrap();
    let medium = Layout::from_size_align(1024, 8).unwrap();
    // Pointer storage comes from the global allocator; reserve it up front
    // so it is part of the baseline, not of the measurement.
    let mut blocks: Vec<NonNull<u8>> = Vec::with_capacity(1_000_000);
    let base = rss();
    let delta = || fmt_bytes(rss().saturating_sub(base));

    fill(a, small, 1_000_000, &mut blocks);
    let after_alloc = delta();
    for p in blocks.drain(..) {
        unsafe { a.deallocate(p, small) };
    }
    let after_free = delta();
    fill(a, medium, 50_000, &mut blocks);
    let after_other = delta();
    for p in blocks.drain(..) {
        unsafe { a.deallocate(p, medium) };
    }
    println!(
        "{:<20} {:>12} {:>12} {:>16}",
        a.name(),
        after_alloc,
        after_free,
        after_other
    );
}

fn main() {
    println!("extra RSS after each phase\n");
    println!(
        "{:<20} {:>12} {:>12} {:>16}",
        "allocator", "1M x 64 B", "freed all", "50k x 1 KiB"
    );
    run(&SystemAllocator);
    run(&SizeClassAllocator::new(1 << 30));
    run(&PagedSizeClasses::new(1 << 30));
}
