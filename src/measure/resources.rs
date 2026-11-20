//! Per-job resource accounting: CPU time and heap memory.
//!
//! Both are measured per thread. A job runs entirely on one worker thread,
//! so "what this thread used while the job ran" is "what the job used".

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::time::Duration;

/// What one job used.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Usage {
    /// CPU time the job's thread actually spent executing.
    pub cpu: Duration,
    /// Total bytes the job allocated, even if it freed them again.
    pub allocated: u64,
    /// Highest number of extra bytes the job held at one moment.
    pub peak: u64,
    /// Bytes still held when the job ended (leaked, or handed to another
    /// thread). Negative if the job freed memory allocated before it started.
    pub retained: i64,
    /// Peak bytes used in the worker's scratch arena. Arena memory comes
    /// straight from the OS, so it is not part of `allocated` or `peak`.
    pub scratch_peak: u64,
}

/// Snapshot taken when a job starts. `finish` turns it into a `Usage`.
pub struct Meter {
    cpu: Duration,
    allocated: u64,
    live: i64,
}

impl Meter {
    pub fn start() -> Self {
        let live = LIVE.with(Cell::get);
        // Restart peak tracking from the current level for this job.
        PEAK.with(|p| p.set(live));
        Meter {
            cpu: thread_cpu_time(),
            allocated: ALLOCATED.with(Cell::get),
            live,
        }
    }

    pub fn finish(self) -> Usage {
        Usage {
            cpu: thread_cpu_time().saturating_sub(self.cpu),
            allocated: ALLOCATED.with(Cell::get) - self.allocated,
            peak: (PEAK.with(Cell::get) - self.live).max(0) as u64,
            retained: LIVE.with(Cell::get) - self.live,
            scratch_peak: 0,
        }
    }
}

/// CPU time used by the calling thread so far (Linux `CLOCK_THREAD_CPUTIME_ID`).
/// Unlike wall time, it does not advance while the thread sleeps or waits.
pub fn thread_cpu_time() -> Duration {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid, writable timespec and the clock id is a
    // constant Linux supports.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
    assert_eq!(rc, 0, "clock_gettime(CLOCK_THREAD_CPUTIME_ID) failed");
    Duration::new(ts.tv_sec as u64, ts.tv_nsec as u32)
}

// Per-thread counters updated by the allocator below. `const` initialisation
// and `Cell` mean reading them never allocates, which matters because the
// allocator itself calls these.
thread_local! {
    static LIVE: Cell<i64> = const { Cell::new(0) };
    static PEAK: Cell<i64> = const { Cell::new(0) };
    static ALLOCATED: Cell<u64> = const { Cell::new(0) };
}

fn on_alloc(size: usize) {
    // `try_with` because allocations can happen while a thread is shutting
    // down, after its thread-locals are gone. Those are simply not counted.
    let _ = LIVE.try_with(|live| {
        let now = live.get() + size as i64;
        live.set(now);
        let _ = PEAK.try_with(|p| p.set(p.get().max(now)));
        let _ = ALLOCATED.try_with(|a| a.set(a.get() + size as u64));
    });
}

fn on_free(size: usize) {
    let _ = LIVE.try_with(|live| live.set(live.get() - size as i64));
}

/// Wraps another allocator (`A`: glibc's `System` by default) and counts
/// bytes per thread. Registered as the global allocator in `lib.rs`.
pub struct TrackingAllocator<A = System>(pub A);

// SAFETY: every call is forwarded unchanged to `A`, which upholds the
// `GlobalAlloc` contract. The counting does not allocate and does not touch
// the memory.
unsafe impl<A: GlobalAlloc> GlobalAlloc for TrackingAllocator<A> {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { self.0.alloc(layout) };
        if !ptr.is_null() {
            on_alloc(layout.size());
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { self.0.alloc_zeroed(layout) };
        if !ptr.is_null() {
            on_alloc(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { self.0.dealloc(ptr, layout) };
        on_free(layout.size());
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let new_ptr = unsafe { self.0.realloc(ptr, layout, new_size) };
        if !new_ptr.is_null() {
            on_free(layout.size());
            on_alloc(new_size);
        }
        new_ptr
    }
}
