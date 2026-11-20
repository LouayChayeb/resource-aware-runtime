//! Producers and consumers passing numbers through a bounded queue:
//! a Mutex around a VecDeque vs. the lock-free RingQueue.
//!
//! Run with: cargo bench --bench queues

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Barrier, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use runtime::RingQueue;

const CAPACITY: usize = 1024;
const ITEMS_PER_PRODUCER: u64 = 1_000_000;
const RUNS: usize = 3;

/// The two queues behind the same two operations.
trait Queue: Sync {
    fn push(&self, v: u64) -> bool;
    fn pop(&self) -> Option<u64>;
}

struct Locked(Mutex<VecDeque<u64>>);

impl Queue for Locked {
    fn push(&self, v: u64) -> bool {
        let mut q = self.0.lock().unwrap();
        if q.len() == CAPACITY {
            return false;
        }
        q.push_back(v);
        true
    }
    fn pop(&self) -> Option<u64> {
        self.0.lock().unwrap().pop_front()
    }
}

impl Queue for RingQueue<u64> {
    fn push(&self, v: u64) -> bool {
        RingQueue::push(self, v).is_ok()
    }
    fn pop(&self) -> Option<u64> {
        RingQueue::pop(self)
    }
}

/// Moves `producers * ITEMS_PER_PRODUCER` numbers through `queue` and returns
/// the time it took.
fn run(queue: &dyn Queue, producers: usize, consumers: usize) -> Duration {
    let total = producers as u64 * ITEMS_PER_PRODUCER;
    let popped = AtomicU64::new(0);
    let start = Barrier::new(producers + consumers + 1);
    // The clock starts when every thread is ready, and is read after the
    // scope returns, which only happens once every thread has finished.
    let started = thread::scope(|s| {
        for _ in 0..producers {
            let start = &start;
            s.spawn(move || {
                start.wait();
                for i in 0..ITEMS_PER_PRODUCER {
                    while !queue.push(i) {
                        std::hint::spin_loop();
                    }
                }
            });
        }
        for _ in 0..consumers {
            let (start, popped) = (&start, &popped);
            s.spawn(move || {
                start.wait();
                while popped.load(Ordering::Relaxed) < total {
                    match queue.pop() {
                        Some(v) => {
                            std::hint::black_box(v);
                            popped.fetch_add(1, Ordering::Relaxed);
                        }
                        None => std::hint::spin_loop(),
                    }
                }
            });
        }
        start.wait();
        Instant::now()
    });
    started.elapsed()
}

fn median(mut samples: Vec<Duration>) -> Duration {
    samples.sort();
    samples[samples.len() / 2]
}

fn main() {
    let cores = thread::available_parallelism().map_or(4, |n| n.get());
    println!(
        "{ITEMS_PER_PRODUCER} items per producer, capacity {CAPACITY}, {cores} logical cores, \
         million items per second (median of {RUNS} runs)\n"
    );
    println!(
        "{:>10} | {:>14} | {:>14} | {:>8}",
        "threads", "Mutex+VecDeque", "RingQueue", "speedup"
    );
    for (p, c) in [(1, 1), (2, 2), (4, 4), (6, 6)] {
        if p + c > cores {
            continue;
        }
        let items = (p as u64 * ITEMS_PER_PRODUCER) as f64;
        let locked = median(
            (0..RUNS)
                .map(|_| run(&Locked(Mutex::new(VecDeque::with_capacity(CAPACITY))), p, c))
                .collect(),
        );
        let ring = median(
            (0..RUNS)
                .map(|_| run(&RingQueue::<u64>::new(CAPACITY), p, c))
                .collect(),
        );
        let rate = |d: Duration| items / d.as_secs_f64() / 1e6;
        println!(
            "{:>10} | {:>14.1} | {:>14.1} | {:>7.1}x",
            format!("{p}p + {c}c"),
            rate(locked),
            rate(ring),
            locked.as_secs_f64() / ring.as_secs_f64()
        );
    }
}
