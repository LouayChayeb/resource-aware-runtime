//! Model checking of the lock-free RingQueue with loom: each test body runs
//! under every possible interleaving of its threads (up to a preemption
//! bound), and loom checks every access to the slots against the memory-
//! ordering rules. A missing Release/Acquire shows up as a failure here even
//! if it would almost never happen on real hardware.
//!
//! Only built with loom enabled:
//!
//!   RUSTFLAGS="--cfg rae_loom" CARGO_TARGET_DIR=target/loom \
//!       cargo test --release --test loom_ring
#![cfg(rae_loom)]

use loom::sync::Arc;
use loom::thread;

use runtime::RingQueue;

/// Explores interleavings with at most `preemptions` forced thread switches
/// (exhaustive search is infeasible; real bugs show up with very few).
fn model(preemptions: usize, f: impl Fn() + Sync + Send + 'static) {
    let mut builder = loom::model::Builder::new();
    builder.preemption_bound = Some(preemptions);
    builder.check(f);
}

/// Pops until `n` values arrived, yielding while the queue is empty.
fn pop_n(q: &RingQueue<usize>, n: usize) -> Vec<usize> {
    let mut got = Vec::new();
    while got.len() < n {
        match q.pop() {
            Some(v) => got.push(v),
            None => thread::yield_now(),
        }
    }
    got
}

fn push(q: &RingQueue<usize>, mut v: usize) {
    while let Err(back) = q.push(v) {
        v = back;
        thread::yield_now();
    }
}

#[test]
fn two_producers_and_a_consumer_lose_and_duplicate_nothing() {
    model(3, || {
        let q = Arc::new(RingQueue::new(2));
        let producers: Vec<_> = (0..2)
            .map(|i| {
                let q = Arc::clone(&q);
                thread::spawn(move || push(&q, i))
            })
            .collect();
        let mut got = pop_n(&q, 2);
        for p in producers {
            p.join().unwrap();
        }
        got.sort();
        assert_eq!(got, [0, 1]);
    });
}

#[test]
fn two_consumers_never_get_the_same_value() {
    // Both values are queued first, so the consumers never wait (waiting
    // consumers spin, and spinning gives loom endless paths to explore); they
    // only race each other on taking a value, which is what this checks.
    model(3, || {
        let q = Arc::new(RingQueue::new(2));
        q.push(10).unwrap();
        q.push(20).unwrap();
        let consumers: Vec<_> = (0..2)
            .map(|_| {
                let q = Arc::clone(&q);
                thread::spawn(move || q.pop())
            })
            .collect();
        let mut got: Vec<usize> = consumers
            .into_iter()
            .map(|c| c.join().unwrap().expect("a value was available"))
            .collect();
        got.sort();
        assert_eq!(got, [10, 20]);
        assert_eq!(q.pop(), None);
    });
}

#[test]
fn slots_are_reused_across_laps_in_order() {
    // Capacity 2, three values: the producer must wait for the consumer to
    // free a slot, and the third value reuses the first slot one lap later.
    model(3, || {
        let q = Arc::new(RingQueue::new(2));
        let producer = {
            let q = Arc::clone(&q);
            thread::spawn(move || {
                for v in 0..3 {
                    push(&q, v);
                }
            })
        };
        assert_eq!(pop_n(&q, 3), [0, 1, 2], "one producer: FIFO order");
        producer.join().unwrap();
    });
}
