//! 1. Reserved vs. resident memory: an mmap'd arena costs no RAM until used.
//! 2. Box vs. arena: build, walk and free a 1M-node tree both ways.
//!
//! Run with: cargo run --release --example arena

use std::hint::black_box;
use std::time::{Duration, Instant};

use runtime::Arena;
use runtime::measure::stats::fmt_bytes;

fn main() {
    reserved_vs_resident();
    println!();
    box_vs_arena();
}

/// Resident memory (RSS) of this process: pages actually in RAM.
fn rss() -> u64 {
    let statm = std::fs::read_to_string("/proc/self/statm").expect("read /proc/self/statm");
    let pages: u64 = statm.split_whitespace().nth(1).unwrap().parse().unwrap();
    // SAFETY: sysconf has no preconditions.
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as u64;
    pages * page_size
}

fn reserved_vs_resident() {
    println!("1. Reserved vs. resident memory");
    let base = rss();
    let show = |step: &str| {
        println!(
            "   {step:<34} RSS {:>10} (+{})",
            fmt_bytes(rss()),
            fmt_bytes(rss().saturating_sub(base))
        )
    };
    show("start");

    let mut arena = Arena::new(1 << 30);
    show("reserved a 1 GiB arena");

    let touched = arena.alloc_slice_fill(256 << 20, 1u8);
    black_box(touched);
    show("wrote 256 MiB into it");

    arena.reset();
    show("reset (pages kept)");

    arena.reset_and_release();
    show("reset_and_release (madvise)");
}

struct BoxNode {
    value: u64,
    left: Option<Box<BoxNode>>,
    right: Option<Box<BoxNode>>,
}

#[derive(Clone, Copy)]
struct ArenaNode<'a> {
    value: u64,
    left: Option<&'a ArenaNode<'a>>,
    right: Option<&'a ArenaNode<'a>>,
}

fn build_box(depth: u32, next: &mut u64) -> Box<BoxNode> {
    *next += 1;
    let value = *next;
    let (left, right) = if depth == 0 {
        (None, None)
    } else {
        (
            Some(build_box(depth - 1, next)),
            Some(build_box(depth - 1, next)),
        )
    };
    Box::new(BoxNode { value, left, right })
}

fn sum_box(node: &BoxNode) -> u64 {
    node.value + node.left.as_deref().map_or(0, sum_box) + node.right.as_deref().map_or(0, sum_box)
}

fn build_arena<'a>(arena: &'a Arena, depth: u32, next: &mut u64) -> &'a ArenaNode<'a> {
    *next += 1;
    let value = *next;
    let (left, right) = if depth == 0 {
        (None, None)
    } else {
        (
            Some(build_arena(arena, depth - 1, next)),
            Some(build_arena(arena, depth - 1, next)),
        )
    };
    arena.alloc(ArenaNode { value, left, right })
}

fn sum_arena(node: &ArenaNode) -> u64 {
    node.value + node.left.map_or(0, sum_arena) + node.right.map_or(0, sum_arena)
}

/// Median of `runs` measurements of (build, walk, free).
fn median(mut samples: Vec<[Duration; 3]>) -> [Duration; 3] {
    let mut out = [Duration::ZERO; 3];
    for (i, slot) in out.iter_mut().enumerate() {
        samples.sort_by_key(|s| s[i]);
        *slot = samples[samples.len() / 2][i];
    }
    out
}

fn box_vs_arena() {
    const DEPTH: u32 = 19; // 2^20 - 1 = 1,048,575 nodes
    const RUNS: usize = 7;
    let nodes = (1u64 << (DEPTH + 1)) - 1;
    println!("2. Build, walk and free a binary tree of {nodes} nodes (median of {RUNS} runs)");

    let mut box_samples = Vec::new();
    for _ in 0..RUNS {
        let t = Instant::now();
        let tree = build_box(DEPTH, &mut 0);
        let build = t.elapsed();
        let t = Instant::now();
        black_box(sum_box(&tree));
        let walk = t.elapsed();
        let t = Instant::now();
        drop(tree);
        box_samples.push([build, walk, t.elapsed()]);
    }

    let mut arena = Arena::new(256 << 20);
    let mut arena_samples = Vec::new();
    for _ in 0..RUNS {
        let t = Instant::now();
        let tree = build_arena(&arena, DEPTH, &mut 0);
        let build = t.elapsed();
        let t = Instant::now();
        black_box(sum_arena(tree));
        let walk = t.elapsed();
        let t = Instant::now();
        arena.reset();
        arena_samples.push([build, walk, t.elapsed()]);
    }

    println!(
        "   {:<7} {:>10} {:>10} {:>10} {:>10}",
        "", "build", "walk", "free", "total"
    );
    for (name, samples) in [("Box", box_samples), ("arena", arena_samples)] {
        let [build, walk, free] = median(samples);
        println!(
            "   {name:<7} {:>10.2?} {:>10.2?} {:>10.2?} {:>10.2?}",
            build,
            walk,
            free,
            build + walk + free
        );
    }
    println!(
        "   node size: Box {} B + allocator overhead, arena {} B",
        std::mem::size_of::<BoxNode>(),
        std::mem::size_of::<ArenaNode>()
    );
}
