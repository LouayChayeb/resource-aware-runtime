use runtime::memory::paged::{HOT_EMPTY_SLABS, PagedSizeClasses};
use runtime::memory::trace::replay;
use runtime::{Arena, RawAllocator, SizeClassAllocator, SystemAllocator, Trace};

fn arena_for(trace: &Trace) -> Arena {
    // Room for every byte plus worst-case alignment padding.
    Arena::new(trace.total_bytes as usize + trace.allocations * 16)
}

#[test]
fn every_allocator_survives_verified_random_traces() {
    for seed in 1..=3 {
        let trace = Trace::generate(seed, 20_000);
        let allocators: Vec<Box<dyn RawAllocator>> = vec![
            Box::new(SystemAllocator),
            Box::new(arena_for(&trace)),
            Box::new(SizeClassAllocator::new(1 << 30)),
            Box::new(PagedSizeClasses::new(1 << 30)),
        ];
        for allocator in &allocators {
            replay(&trace, allocator.as_ref(), true).unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        }
    }
}

#[test]
fn the_paged_allocator_gives_everything_back_once_all_is_freed() {
    let trace = Trace::generate(11, 50_000);
    let paged = PagedSizeClasses::new(1 << 30);
    replay(&trace, &paged, true).unwrap();
    let s = paged.stats();
    // Every block was freed: no slab serves a class any more, a few are kept
    // hot, and every other slab's memory went back to the OS.
    assert_eq!(s.slabs_in_use, 0, "{s:?}");
    assert_eq!(s.hot_empty, HOT_EMPTY_SLABS);
    assert_eq!(s.released, s.slabs_touched - HOT_EMPTY_SLABS);
    assert!(s.slab_reuses > 0, "slabs were reused across classes: {s:?}");
}

#[test]
fn size_classes_reuse_freed_memory_but_the_arena_does_not() {
    let trace = Trace::generate(42, 50_000);

    let sizes = SizeClassAllocator::new(1 << 30);
    replay(&trace, &sizes, false).unwrap();
    let slab_bytes = sizes.stats().slab_bytes();

    let arena = arena_for(&trace);
    replay(&trace, &arena, false).unwrap();

    // Size classes need roughly the peak live memory (plus rounding); the
    // arena needs every byte ever allocated.
    assert!(
        slab_bytes < arena.used() as u64 / 2,
        "slabs {slab_bytes}, arena {}",
        arena.used()
    );
    assert!(arena.used() as u64 >= trace.total_bytes);
}

#[test]
fn rounding_to_size_classes_wastes_a_bounded_share() {
    let trace = Trace::generate(9, 50_000);
    let sizes = SizeClassAllocator::new(1 << 30);
    replay(&trace, &sizes, false).unwrap();
    let f = sizes.stats().internal_fragmentation();
    // Rounding up to the next power of two wastes under half of each block.
    assert!(f > 0.0 && f < 0.5, "fragmentation {f}");
}
