//! A bounded multi-producer, multi-consumer queue with no lock
//! (Dmitry Vyukov's array-based design).
//!
//! The buffer is a ring of slots. Each slot has a sequence number that says
//! whose turn it is:
//!
//! ```text
//! seq == pos        the slot is free for the producer that claims position `pos`
//! seq == pos + 1    the slot holds the value written at `pos`, ready to pop
//! ```
//!
//! A producer claims a position by moving `enqueue_pos` forward with a
//! compare-and-swap (CAS), writes its value, then publishes it by setting the
//! slot's `seq` to `pos + 1`. A consumer claims a position on `dequeue_pos`
//! the same way, reads the value, and frees the slot for the producer one lap
//! later by setting `seq` to `pos + capacity`.
//!
//! Memory ordering, the part that makes it correct:
//! - Publishing `seq` uses `Release` and reading it uses `Acquire`. Together
//!   they guarantee that a consumer who sees `seq == pos + 1` also sees the
//!   value written before it. Without them, the CPU or compiler could make the
//!   new `seq` visible before the value, and the consumer would read garbage.
//! - The position counters only hand out tickets; the data handover goes
//!   through `seq`, so the CAS on them can be `Relaxed`.
//!
//! "Lock-free" means some thread always makes progress: a thread that loses a
//! CAS retries, but only because another thread won. No thread ever waits for
//! another to release something. The trade-off: the queue is bounded, and a
//! full queue (or empty one) returns immediately instead of waiting.

use std::mem::MaybeUninit;
use std::sync::atomic::Ordering;

use super::prim::{AtomicUsize, UnsafeCell};

use super::CachePadded;

struct Slot<T> {
    seq: AtomicUsize,
    value: UnsafeCell<MaybeUninit<T>>,
}

pub struct RingQueue<T> {
    slots: Box<[Slot<T>]>,
    /// `capacity - 1`; capacity is a power of two, so `pos & mask` is the index.
    mask: usize,
    // Producers hammer one counter and consumers the other. On the same cache
    // line, every push would slow down every pop (false sharing).
    enqueue_pos: CachePadded<AtomicUsize>,
    dequeue_pos: CachePadded<AtomicUsize>,
}

// SAFETY: values move between threads through the queue, so `T: Send` is
// required and enough. Slot access is coordinated by the sequence numbers:
// exactly one thread owns a slot between claiming it and publishing it.
unsafe impl<T: Send> Send for RingQueue<T> {}
unsafe impl<T: Send> Sync for RingQueue<T> {}

impl<T> RingQueue<T> {
    /// A queue holding up to `capacity` values. `capacity` must be a power of
    /// two and at least 2.
    pub fn new(capacity: usize) -> Self {
        assert!(
            capacity >= 2 && capacity.is_power_of_two(),
            "capacity must be a power of two, at least 2"
        );
        let slots = (0..capacity)
            .map(|i| Slot {
                seq: AtomicUsize::new(i),
                value: UnsafeCell::new(MaybeUninit::uninit()),
            })
            .collect();
        RingQueue {
            slots,
            mask: capacity - 1,
            enqueue_pos: CachePadded(AtomicUsize::new(0)),
            dequeue_pos: CachePadded(AtomicUsize::new(0)),
        }
    }

    pub fn capacity(&self) -> usize {
        self.mask + 1
    }

    /// Adds `value`, or gives it back if the queue is full.
    pub fn push(&self, value: T) -> Result<(), T> {
        let mut pos = self.enqueue_pos.load(Ordering::Relaxed);
        loop {
            let slot = &self.slots[pos & self.mask];
            let seq = slot.seq.load(Ordering::Acquire);
            // Wrapping difference read as signed: works after the counters
            // overflow too.
            let diff = seq.wrapping_sub(pos) as isize;
            if diff == 0 {
                // The slot is free for position `pos`: try to claim it.
                match self.enqueue_pos.compare_exchange_weak(
                    pos,
                    pos.wrapping_add(1),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        // SAFETY: winning the CAS made this thread the only
                        // owner of the slot until `seq` is published below.
                        slot.value.with_mut(|v| unsafe { (*v).write(value) });
                        slot.seq.store(pos.wrapping_add(1), Ordering::Release);
                        return Ok(());
                    }
                    // Another producer took `pos`; try the position it left.
                    Err(current) => pos = current,
                }
            } else if diff < 0 {
                // The slot still holds a value from one lap ago: full.
                return Err(value);
            } else {
                // Another producer claimed `pos` meanwhile; catch up.
                pos = self.enqueue_pos.load(Ordering::Relaxed);
            }
        }
    }

    /// Takes the oldest value, or `None` if the queue is empty.
    pub fn pop(&self) -> Option<T> {
        let mut pos = self.dequeue_pos.load(Ordering::Relaxed);
        loop {
            let slot = &self.slots[pos & self.mask];
            let seq = slot.seq.load(Ordering::Acquire);
            let diff = seq.wrapping_sub(pos.wrapping_add(1)) as isize;
            if diff == 0 {
                // The slot holds the value for position `pos`: try to claim it.
                match self.dequeue_pos.compare_exchange_weak(
                    pos,
                    pos.wrapping_add(1),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        // SAFETY: the Acquire load saw the producer's Release
                        // store, so the value is fully written, and winning the
                        // CAS made this thread its only reader.
                        let value = slot.value.with_mut(|v| unsafe { (*v).assume_init_read() });
                        // Free the slot for the producer one lap later.
                        slot.seq
                            .store(pos.wrapping_add(self.mask + 1), Ordering::Release);
                        return Some(value);
                    }
                    Err(current) => pos = current,
                }
            } else if diff < 0 {
                // Nothing published at this position yet: empty.
                return None;
            } else {
                pos = self.dequeue_pos.load(Ordering::Relaxed);
            }
        }
    }

    /// Approximate number of values: exact only when no thread is pushing or
    /// popping at the same moment.
    pub fn len(&self) -> usize {
        let tail = self.enqueue_pos.load(Ordering::Relaxed);
        let head = self.dequeue_pos.load(Ordering::Relaxed);
        tail.wrapping_sub(head).min(self.capacity())
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<T> Drop for RingQueue<T> {
    /// Values still in the queue are dropped properly, not leaked.
    fn drop(&mut self) {
        while self.pop().is_some() {}
    }
}

// Loom atomics only work inside loom::model, so these run in normal builds.
#[cfg(all(test, not(rae_loom)))]
mod tests {
    use super::*;

    #[test]
    fn values_come_out_in_order() {
        let q = RingQueue::new(4);
        for i in 0..4 {
            q.push(i).unwrap();
        }
        assert_eq!(q.push(99), Err(99), "a full queue gives the value back");
        assert_eq!(q.len(), 4);
        for i in 0..4 {
            assert_eq!(q.pop(), Some(i));
        }
        assert_eq!(q.pop(), None);
    }

    #[test]
    fn slots_are_reused_lap_after_lap() {
        let q = RingQueue::new(2);
        for i in 0..1000 {
            q.push(i).unwrap();
            assert_eq!(q.pop(), Some(i));
        }
        assert!(q.is_empty());
    }

    #[test]
    fn positions_keep_working_after_the_counters_wrap_around() {
        let q = RingQueue::new(4);
        // Start both counters just below usize::MAX, as if after a very long run.
        let start = usize::MAX - 5;
        q.enqueue_pos.store(start, Ordering::Relaxed);
        q.dequeue_pos.store(start, Ordering::Relaxed);
        for (i, slot) in q.slots.iter().enumerate() {
            // The slot that position `start + k` maps to must expect it.
            let k = (i.wrapping_sub(start)) & q.mask;
            slot.seq.store(start.wrapping_add(k), Ordering::Relaxed);
        }
        for i in 0..20 {
            q.push(i).unwrap();
            assert_eq!(q.pop(), Some(i));
        }
    }

    #[test]
    fn leftover_values_are_dropped_with_the_queue() {
        use std::rc::Rc;
        let counter = Rc::new(());
        {
            let q = RingQueue::new(8);
            for _ in 0..5 {
                q.push(Rc::clone(&counter)).unwrap();
            }
        }
        assert_eq!(Rc::strong_count(&counter), 1);
    }

    #[test]
    #[should_panic(expected = "power of two")]
    fn capacity_must_be_a_power_of_two() {
        RingQueue::<u8>::new(6);
    }
}
