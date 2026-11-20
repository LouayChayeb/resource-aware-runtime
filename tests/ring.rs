//! Many threads pushing and popping at once: every value must come out
//! exactly once, and each producer's values in the order it pushed them.
//!
//! Waiting threads yield their core instead of spinning, so the tests stay
//! fast on machines with fewer cores than test threads (like CI runners).

use std::sync::Barrier;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;

use runtime::RingQueue;

const PRODUCERS: u64 = 4;
const CONSUMERS: usize = 4;
const PER_PRODUCER: u64 = 200_000;

/// Packs (producer, sequence number) into one value.
fn encode(producer: u64, n: u64) -> u64 {
    (producer << 32) | n
}

fn decode(v: u64) -> (usize, u64) {
    ((v >> 32) as usize, v & 0xFFFF_FFFF)
}

#[test]
fn every_value_arrives_exactly_once_and_in_order_per_producer() {
    // Small capacity on purpose: the queue is full or empty all the time,
    // which exercises both edge cases and the wrap-around constantly.
    let queue = RingQueue::new(64);
    let total = PRODUCERS * PER_PRODUCER;
    let popped = AtomicU64::new(0);
    let start = Barrier::new(PRODUCERS as usize + CONSUMERS);

    let received: Vec<Vec<u64>> = thread::scope(|s| {
        for p in 0..PRODUCERS {
            let (queue, start) = (&queue, &start);
            s.spawn(move || {
                start.wait();
                for n in 0..PER_PRODUCER {
                    let mut value = encode(p, n);
                    // Full: take the value back and retry.
                    while let Err(v) = queue.push(value) {
                        value = v;
                        thread::yield_now();
                    }
                }
            });
        }
        let consumers: Vec<_> = (0..CONSUMERS)
            .map(|_| {
                let (queue, start, popped) = (&queue, &start, &popped);
                s.spawn(move || {
                    start.wait();
                    let mut mine = Vec::new();
                    while popped.load(Ordering::Relaxed) < total {
                        match queue.pop() {
                            Some(v) => {
                                mine.push(v);
                                popped.fetch_add(1, Ordering::Relaxed);
                            }
                            None => thread::yield_now(),
                        }
                    }
                    mine
                })
            })
            .collect();
        consumers.into_iter().map(|h| h.join().unwrap()).collect()
    });

    // Exactly once: every (producer, n) seen one time.
    let mut seen = vec![vec![false; PER_PRODUCER as usize]; PRODUCERS as usize];
    let mut count = 0;
    for &v in received.iter().flatten() {
        let (p, n) = decode(v);
        assert!(
            !seen[p][n as usize],
            "producer {p} value {n} received twice"
        );
        seen[p][n as usize] = true;
        count += 1;
    }
    assert_eq!(count, total);

    // In order: within one consumer, a producer's values only increase. A
    // FIFO queue can't hand out a later value of the same producer first.
    for mine in &received {
        let mut last = [None::<u64>; PRODUCERS as usize];
        for &v in mine {
            let (p, n) = decode(v);
            if let Some(prev) = last[p] {
                assert!(n > prev, "producer {p}: {n} after {prev}");
            }
            last[p] = Some(n);
        }
    }
    assert!(queue.is_empty());
}

#[test]
fn boxed_values_are_neither_lost_nor_freed_twice() {
    // Heap values make ownership mistakes visible: a value read twice would
    // be freed twice (a crash), a value never read would never be freed.
    let queue: RingQueue<Box<u64>> = RingQueue::new(16);
    let sum = AtomicU64::new(0);
    thread::scope(|s| {
        for t in 0..4u64 {
            let queue = &queue;
            s.spawn(move || {
                for i in 0..10_000 {
                    let mut value = Box::new(t * 10_000 + i);
                    while let Err(v) = queue.push(value) {
                        value = v;
                        thread::yield_now();
                    }
                }
            });
        }
        for _ in 0..4 {
            let (queue, sum) = (&queue, &sum);
            s.spawn(move || {
                for _ in 0..10_000 {
                    loop {
                        if let Some(v) = queue.pop() {
                            sum.fetch_add(*v, Ordering::Relaxed);
                            break;
                        }
                        thread::yield_now();
                    }
                }
            });
        }
    });
    let n = 40_000u64;
    assert_eq!(sum.load(Ordering::Relaxed), n * (n - 1) / 2);
}
