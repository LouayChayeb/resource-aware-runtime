//! A work-stealing executor for many small tasks that spawn more tasks
//! (fork-join), next to a central-queue version of the same code.
//!
//! **Central queue** (`Mode::Central`): every task goes into one shared
//! queue, so every push and pop of every worker takes the same lock. With
//! many tiny tasks, workers spend their time waiting for that lock.
//!
//! **Work stealing** (`Mode::Stealing`): each worker has its own deque.
//!
//! ```text
//!   worker 0 deque: [ oldest ... newest ]   <- worker 0 pushes and pops here (LIFO)
//!                     ^ other workers steal here (FIFO) when they run out
//! ```
//!
//! - A task spawned by a running task goes into *its own worker's* deque, and
//!   that worker runs the newest task first: its data is likely still in the
//!   core's cache, and only this worker touches this end, so its lock is
//!   almost never contended.
//! - A worker with nothing to do steals the *oldest* task of another worker.
//!   In fork-join work the oldest task is the biggest (it hasn't been split
//!   yet), so one steal brings a lot of work and steals stay rare.
//!
//! Each deque here is a small `Mutex<VecDeque>`. Production executors use
//! lock-free deques (Chase-Lev); the scheduling idea is the same.
//!
//! Known bottleneck: `pending` is one counter that every spawn and every
//! finished task updates, so with tiny tasks all cores still fight over its
//! cache line (see `benches/steal.rs`, the empty-task tree). Per-worker
//! counters, summed only when someone waits, would remove it.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::sync::CachePadded;

type Task = Box<dyn FnOnce() + Send + 'static>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// One queue shared by all workers.
    Central,
    /// One deque per worker; idle workers steal.
    Stealing,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct StealStats {
    /// Tasks a worker took from its own deque.
    pub local: u64,
    /// Tasks a worker took from another worker's deque.
    pub stolen: u64,
    pub panicked: u64,
}

struct Shared {
    mode: Mode,
    /// One per worker (only the first is used in `Central` mode).
    deques: Vec<CachePadded<Mutex<VecDeque<Task>>>>,
    /// Tasks spawned but not finished yet.
    pending: AtomicUsize,
    /// Sleeping workers and `wait` callers park here.
    sleep: Mutex<()>,
    wake: Condvar,
    shutting_down: AtomicBool,
    next_outside: AtomicUsize,
    local: AtomicU64,
    stolen: AtomicU64,
    panicked: AtomicU64,
}

thread_local! {
    /// Set on worker threads: their pool and their own deque's index.
    static CURRENT: RefCell<Option<(Arc<Shared>, usize)>> = const { RefCell::new(None) };
}

impl Shared {
    fn deque_for_new_task(&self, from_worker: Option<usize>) -> usize {
        match (self.mode, from_worker) {
            (Mode::Central, _) => 0,
            // Spawned by a task: stays on the same worker.
            (Mode::Stealing, Some(me)) => me,
            // From outside the pool: spread round-robin.
            (Mode::Stealing, None) => {
                self.next_outside.fetch_add(1, Ordering::Relaxed) % self.deques.len()
            }
        }
    }

    fn push(&self, task: Task, from_worker: Option<usize>) {
        self.pending.fetch_add(1, Ordering::SeqCst);
        let i = self.deque_for_new_task(from_worker);
        self.deques[i].lock().unwrap().push_back(task);
        self.wake.notify_one();
    }

    /// Own deque first (newest task), then the others (oldest task).
    fn find_task(&self, me: usize) -> Option<Task> {
        if self.mode == Mode::Central {
            let task = self.deques[0].lock().unwrap().pop_front();
            if task.is_some() {
                self.local.fetch_add(1, Ordering::Relaxed);
            }
            return task;
        }
        if let Some(task) = self.deques[me].lock().unwrap().pop_back() {
            self.local.fetch_add(1, Ordering::Relaxed);
            return Some(task);
        }
        let n = self.deques.len();
        for offset in 1..n {
            let victim = (me + offset) % n;
            if let Some(task) = self.deques[victim].lock().unwrap().pop_front() {
                self.stolen.fetch_add(1, Ordering::Relaxed);
                return Some(task);
            }
        }
        None
    }

    fn run(&self, task: Task) {
        if panic::catch_unwind(AssertUnwindSafe(task)).is_err() {
            self.panicked.fetch_add(1, Ordering::Relaxed);
        }
        if self.pending.fetch_sub(1, Ordering::SeqCst) == 1 {
            // Last task done: wake `wait` callers. Taking the lock first means
            // a caller can't miss this between checking `pending` and sleeping.
            let _guard = self.sleep.lock().unwrap();
            self.wake.notify_all();
        }
    }
}

fn worker_loop(shared: Arc<Shared>, me: usize) {
    CURRENT.with(|c| *c.borrow_mut() = Some((Arc::clone(&shared), me)));
    let mut idle_rounds = 0u32;
    loop {
        if let Some(task) = shared.find_task(me) {
            idle_rounds = 0;
            shared.run(task);
            continue;
        }
        if shared.shutting_down.load(Ordering::SeqCst) && shared.pending.load(Ordering::SeqCst) == 0
        {
            break;
        }
        // Nothing found: spin briefly (new work often appears within
        // microseconds in fork-join), then sleep until woken.
        idle_rounds += 1;
        if idle_rounds < 64 {
            thread::yield_now();
        } else {
            let guard = shared.sleep.lock().unwrap();
            // Timed, so a wake-up that raced with going to sleep only costs
            // a millisecond, never a hang.
            let _ = shared
                .wake
                .wait_timeout(guard, Duration::from_millis(1))
                .unwrap();
        }
    }
    CURRENT.with(|c| *c.borrow_mut() = None);
}

pub struct StealPool {
    shared: Arc<Shared>,
    threads: Vec<JoinHandle<()>>,
}

impl StealPool {
    pub fn new(workers: usize, mode: Mode) -> Self {
        assert!(workers > 0);
        let shared = Arc::new(Shared {
            mode,
            deques: (0..workers)
                .map(|_| CachePadded(Mutex::new(VecDeque::new())))
                .collect(),
            pending: AtomicUsize::new(0),
            sleep: Mutex::new(()),
            wake: Condvar::new(),
            shutting_down: AtomicBool::new(false),
            next_outside: AtomicUsize::new(0),
            local: AtomicU64::new(0),
            stolen: AtomicU64::new(0),
            panicked: AtomicU64::new(0),
        });
        let threads = (0..workers)
            .map(|i| {
                let shared = Arc::clone(&shared);
                thread::Builder::new()
                    .name(format!("steal-{i}"))
                    .spawn(move || worker_loop(shared, i))
                    .expect("failed to spawn worker")
            })
            .collect();
        StealPool { shared, threads }
    }

    /// Runs `task` on the pool. Called from inside a task of this pool, the
    /// task goes onto the calling worker's own deque.
    pub fn spawn(&self, task: impl FnOnce() + Send + 'static) {
        let me = CURRENT.with(|c| {
            c.borrow()
                .as_ref()
                .filter(|(s, _)| Arc::ptr_eq(s, &self.shared))
                .map(|(_, i)| *i)
        });
        self.shared.push(Box::new(task), me);
    }

    /// Blocks until every spawned task (including tasks they spawned) is done.
    pub fn wait(&self) {
        let mut guard = self.shared.sleep.lock().unwrap();
        while self.shared.pending.load(Ordering::SeqCst) > 0 {
            guard = self.shared.wake.wait(guard).unwrap();
        }
    }

    pub fn stats(&self) -> StealStats {
        StealStats {
            local: self.shared.local.load(Ordering::Relaxed),
            stolen: self.shared.stolen.load(Ordering::Relaxed),
            panicked: self.shared.panicked.load(Ordering::Relaxed),
        }
    }
}

/// Spawns `task` on the pool the calling task runs on. Panics when called
/// outside a `StealPool` worker.
pub fn spawn(task: impl FnOnce() + Send + 'static) {
    CURRENT.with(|c| {
        let current = c.borrow();
        let (shared, me) = current
            .as_ref()
            .expect("steal::spawn called outside a StealPool task");
        shared.push(Box::new(task), Some(*me));
    });
}

impl Drop for StealPool {
    /// Finishes every task, then stops the workers.
    fn drop(&mut self) {
        self.wait();
        self.shared.shutting_down.store(true, Ordering::SeqCst);
        self.shared.wake.notify_all();
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
    }
}
