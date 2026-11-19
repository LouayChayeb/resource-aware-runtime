use std::alloc::Layout;
use std::ptr::NonNull;
use std::sync::mpsc;
use std::thread;

use runtime::memory::trace::replay;
use runtime::{RawAllocator, SharedSizeClasses, Trace};

const THREADS: u64 = 4;

#[test]
fn threads_with_their_own_caches_survive_verified_traces() {
    let shared = SharedSizeClasses::new(1 << 32);
    thread::scope(|s| {
        for t in 0..THREADS {
            let shared = &shared;
            s.spawn(move || {
                let trace = Trace::generate(100 + t, 20_000);
                let cache = shared.thread_cache();
                replay(&trace, &cache, true).unwrap();
            });
        }
    });
}

#[test]
fn threads_sharing_the_locked_central_lists_survive_verified_traces() {
    let shared = SharedSizeClasses::new(1 << 32);
    thread::scope(|s| {
        for t in 0..THREADS {
            let shared = &shared;
            s.spawn(move || {
                let trace = Trace::generate(200 + t, 20_000);
                replay(&trace, shared, true).unwrap();
            });
        }
    });
}

/// Thread A allocates 10,000 blocks, then hands them to thread B, which frees
/// them. Done twice. Both rounds hold the same 10,000 blocks at their peak, so
/// the second round must reuse what B freed instead of cutting new slabs.
#[test]
fn blocks_freed_on_another_thread_are_reused() {
    let shared = SharedSizeClasses::new(1 << 30);
    let layout = Layout::from_size_align(48, 8).unwrap();
    let round = || {
        let (tx, rx) = mpsc::channel::<usize>();
        thread::scope(|s| {
            s.spawn(|| {
                let cache = shared.thread_cache();
                let blocks: Vec<usize> = (0..10_000u32)
                    .map(|i| {
                        let p = cache.allocate(layout).unwrap();
                        unsafe { p.as_ptr().cast::<u32>().write(i) };
                        p.as_ptr() as usize
                    })
                    .collect();
                for addr in blocks {
                    tx.send(addr).unwrap();
                }
                drop(tx);
            });
            s.spawn(|| {
                let cache = shared.thread_cache();
                for (i, addr) in rx.into_iter().enumerate() {
                    let p = NonNull::new(addr as *mut u8).unwrap();
                    assert_eq!(unsafe { p.as_ptr().cast::<u32>().read() }, i as u32);
                    unsafe { cache.deallocate(p, layout) };
                }
            });
        });
        shared.slabs()
    };
    let after_first = round();
    let after_second = round();
    assert_eq!(after_first, after_second, "second round cut new slabs");
}

#[test]
fn caches_take_far_fewer_locks_than_the_central_lists() {
    let trace = Trace::generate(5, 50_000);

    let central = SharedSizeClasses::new(1 << 30);
    replay(&trace, &central, false).unwrap();

    let cached = SharedSizeClasses::new(1 << 30);
    {
        let cache = cached.thread_cache();
        replay(&trace, &cache, false).unwrap();
    }

    let ops = trace.ops.len() as u64;
    assert!(
        central.locks_taken() >= ops * 9 / 10,
        "central {}",
        central.locks_taken()
    );
    assert!(
        cached.locks_taken() < ops / 10,
        "cached {}",
        cached.locks_taken()
    );
}
