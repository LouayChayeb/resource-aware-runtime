use std::hint::black_box;

use runtime::{Arena, WorkerPool, scratch};

const MIB: u64 = 1 << 20;

#[derive(Clone, Copy)]
struct Node<'a> {
    value: u64,
    next: Option<&'a Node<'a>>,
}

#[test]
fn nodes_can_point_at_each_other() {
    let arena = Arena::new(1 << 20);
    let mut head: Option<&Node> = None;
    for value in 1..=100 {
        head = Some(arena.alloc(Node { value, next: head }));
    }
    let mut sum = 0;
    let mut cursor = head;
    while let Some(node) = cursor {
        sum += node.value;
        cursor = node.next;
    }
    assert_eq!(sum, 5050);
}

#[test]
#[should_panic(expected = "arena full")]
fn overfilling_panics_with_a_clear_message() {
    let arena = Arena::new(1024);
    arena.alloc_slice_fill(2048, 0u8);
}

#[test]
fn a_job_can_use_its_workers_scratch_arena() {
    let mut pool = WorkerPool::new(1);
    pool.submit("uses scratch", || {
        scratch(|arena| {
            let buffer = arena.alloc_slice_fill(10 << 20, 1u8);
            black_box(buffer.iter().map(|&b| b as u64).sum::<u64>());
        });
    });
    pool.submit("uses nothing", || {});
    let reports = pool.shutdown();

    let first = &reports[0].usage;
    assert!(first.scratch_peak >= 10 * MIB);
    // Arena memory doesn't go through the global allocator.
    assert!(first.allocated < MIB, "allocated = {}", first.allocated);
    // The arena was emptied before the next job ran.
    assert_eq!(reports[1].usage.scratch_peak, 0);
}

#[test]
fn a_panicking_job_still_leaves_a_clean_arena() {
    let mut pool = WorkerPool::new(1);
    pool.submit("fills then panics", || {
        scratch(|arena| {
            arena.alloc_slice_fill(1 << 20, 1u8);
            panic!("boom");
        })
    });
    pool.submit("checks", || {
        assert_eq!(scratch(|arena| arena.used()), 0);
    });
    let reports = pool.shutdown();
    assert!(reports[0].usage.scratch_peak >= MIB);
    assert_eq!(reports[1].outcome, runtime::Outcome::Completed);
}
