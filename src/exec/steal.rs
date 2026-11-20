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
//! Counting is per worker too: a single shared "tasks pending" counter, which
//! every spawn and every finish would update, made all cores fight over one
//! cache line with tiny tasks. Each worker now counts on its own line, and
//! `wait` adds the counts up (see `Shared::all_done` for why that is safe).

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

/// Counters each worker updates on its own cache line, so counting never
/// makes workers contend. Read (summed) only by `wait` and `stats`.
#[derive(Default)]
struct Counters {
    /// Tasks spawned by this worker (the last slot: spawned from outside).
    spawned: AtomicU64,
    /// Tasks this worker finished running.
    finished: AtomicU64,
    local: AtomicU64,
    stolen: AtomicU64,
}

struct Shared {
    mode: Mode,
    /// One per worker (only the first is used in `Central` mode).
    deques: Vec<CachePadded<Mutex<VecDeque<Task>>>>,
    /// One per worker, plus one for spawns from outside the pool.
    counters: Vec<CachePadded<Counters>>,
    /// Sleeping workers and `wait` callers park here.
    sleep: Mutex<()>,
    wake: Condvar,
    shutting_down: AtomicBool,
    next_outside: AtomicUsize,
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
        // Count before the task becomes visible, so it can't finish (and be
        // counted as finished) before it is counted as spawned.
        let slot = from_worker.unwrap_or(self.counters.len() - 1);
        self.counters[slot].spawned.fetch_add(1, Ordering::SeqCst);
        let i = self.deque_for_new_task(from_worker);
        self.deques[i].lock().unwrap().push_back(task);
        self.wake.notify_one();
    }

    /// Own deque first (newest task), then the others (oldest task).
    fn find_task(&self, me: usize) -> Option<Task> {
        let mine = &self.counters[me];
        if self.mode == Mode::Central {
            let task = self.deques[0].lock().unwrap().pop_front();
            if task.is_some() {
                mine.local.fetch_add(1, Ordering::Relaxed);
            }
            return task;
        }
        if let Some(task) = self.deques[me].lock().unwrap().pop_back() {
            mine.local.fetch_add(1, Ordering::Relaxed);
            return Some(task);
        }
        let n = self.deques.len();
        for offset in 1..n {
            let victim = (me + offset) % n;
            if let Some(task) = self.deques[victim].lock().unwrap().pop_front() {
                mine.stolen.fetch_add(1, Ordering::Relaxed);
                return Some(task);
            }
        }
        None
    }

    fn run(&self, task: Task, me: usize) {
        if panic::catch_unwind(AssertUnwindSafe(task)).is_err() {
            self.panicked.fetch_add(1, Ordering::Relaxed);
        }
        self.counters[me].finished.fetch_add(1, Ordering::SeqCst);
    }

    /// Whether every spawned task has finished.
    ///
    /// Both totals only grow, and they keep changing while we add them up,
    /// so the order of reading matters. Finished counts are read *first*:
    ///
    /// - A task that finished was spawned earlier, so it is in the spawned
    ///   total too (read later). Finished can never exceed spawned.
    /// - If work remains, some task is queued or running. A running task was
    ///   spawned but hasn't finished: it makes spawned > finished. A task
    ///   spawned while we read was spawned by a running task, which is
    ///   itself still unfinished. Either way the totals differ.
    ///
    /// So equal totals mean everything really is done.
    fn all_done(&self) -> bool {
        let finished: u64 = self
            .counters
            .iter()
            .map(|c| c.finished.load(Ordering::SeqCst))
            .sum();
        let spawned: u64 = self
            .counters
            .iter()
            .map(|c| c.spawned.load(Ordering::SeqCst))
            .sum();
        finished == spawned
    }
}

fn worker_loop(shared: Arc<Shared>, me: usize) {
    CURRENT.with(|c| *c.borrow_mut() = Some((Arc::clone(&shared), me)));
    let mut idle_rounds = 0u32;
    loop {
        if let Some(task) = shared.find_task(me) {
            idle_rounds = 0;
            shared.run(task, me);
            continue;
        }
        if shared.shutting_down.load(Ordering::SeqCst) && shared.all_done() {
            break;
        }
        // Nothing found: spin briefly (new work often appears within
        // microseconds in fork-join), then sleep until woken. The first time
        // a worker runs out of work, it wakes `wait` callers so they can
        // check whether everything is done.
        idle_rounds += 1;
        if idle_rounds == 1 {
            shared.wake.notify_all();
        }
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
            counters: (0..=workers).map(|_| CachePadded::default()).collect(),
            sleep: Mutex::new(()),
            wake: Condvar::new(),
            shutting_down: AtomicBool::new(false),
            next_outside: AtomicUsize::new(0),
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
        while !self.shared.all_done() {
            // Woken when a worker runs out of work; the timeout covers a
            // wake-up that happened just before we started waiting.
            guard = self
                .shared
                .wake
                .wait_timeout(guard, Duration::from_millis(1))
                .unwrap()
                .0;
        }
    }

    pub fn stats(&self) -> StealStats {
        let sum = |f: fn(&Counters) -> &AtomicU64| -> u64 {
            self.shared
                .counters
                .iter()
                .map(|c| f(c).load(Ordering::Relaxed))
                .sum()
        };
        StealStats {
            local: sum(|c| &c.local),
            stolen: sum(|c| &c.stolen),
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
