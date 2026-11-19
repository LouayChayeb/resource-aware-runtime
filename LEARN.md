# What to understand

These are the main concepts behind this runtime, in the order the code uses them.
Tick each one when you can explain it without notes.
"Where" points to the code that depends on it.

## 1. Running jobs in parallel (now)

- [ ] **Processes vs. threads**: separate memory vs. shared memory. Where: `src/pool.rs`, where every worker is a thread in one process.
- [ ] **CPU cores and context switches**: why a pool has about one worker per core, not one thread per job. Where: `WorkerPool::new`.
- [ ] **Race conditions and mutexes**: why the shared queue is behind a `Mutex`. Where: `Shared.state`.
- [ ] **Condition variables**: how idle workers sleep until a job arrives, without spinning. Where: `Shared.job_ready`, `worker_loop`.
- [ ] **Deadlocks and lock contention**: why the lock is released *before* a job runs. Where: the inner block in `worker_loop`.
- [ ] **Message passing (channels)**: how workers send results back without sharing memory. Where: `mpsc::channel` in `WorkerPool::new`.
- [ ] **Graceful shutdown**: finish queued work, then stop the threads. Where: `WorkerPool::shutdown`.
- [ ] **Failure isolation**: one job crashing must not kill a worker. Where: `catch_unwind` in `worker_loop`.
- [ ] **Queueing time vs. run time**: how long a job waited vs. how long it ran. Where: `JobReport.waited` and `JobReport.ran`.
- [ ] **CPU-bound vs. I/O-bound work**: what each kind of job does with a core. Where: `src/bin/scaling.rs`.

Rust for this part: closures, `FnOnce`, `Send`/`'static`, `Box<dyn ...>`, `Arc`, `Mutex`, `Condvar`, `mpsc`, `Drop`, panics and `catch_unwind`.

## 2. Measuring (next)

- [ ] **Throughput vs. latency**. Where: `Summary` in `src/stats.rs`.
- [ ] **Percentiles (P50/P95/P99) and tail latency**. Where: `nearest_rank` and `Percentiles` in `src/stats.rs`.
- [ ] **Benchmark method**: warm-up, repeat runs, variance, release builds. Where: `src/bin/scaling.rs` (warm-up only for now).
- [ ] **Amdahl's law and scaling limits**: why adding workers stops helping. Where: `src/bin/scaling.rs`.
- [ ] **Little's Law**: average jobs in the system = arrival rate × average time each job spends in the system

## 3. Memory (allocator sprints)

- [ ] **Wall time vs. CPU time**: a sleeping thread uses wall time but no CPU time. Where: `thread_cpu_time` in `src/resources.rs`.
- [ ] **System calls and `libc`**: how Rust calls Linux directly (`clock_gettime`). Where: `src/resources.rs`.
- [ ] **The global allocator**: every `Vec`/`Box`/`String` goes through it, and you can replace it. Where: `TrackingAllocator` in `src/resources.rs`, registered in `src/lib.rs`.
- [ ] **Thread-local storage**: per-thread counters with no locking. Where: `thread_local!` in `src/resources.rs`.
- [ ] **Allocated vs. peak vs. retained (leaks)**. Where: `Usage` in `src/resources.rs`.
- [ ] **Stack vs. heap**
- [ ] **Virtual memory, pages, page faults, TLB**
- [ ] **System calls for memory**: `mmap`, `munmap`, `brk`
- [ ] **Alignment and padding**
- [ ] **Fragmentation**: internal vs. external
- [ ] **CPU caches**: cache lines, locality, the memory hierarchy
- [ ] **Allocator designs**: bump/arena, free list, size classes, slab, buddy
- [ ] **Thread-local caches**: why per-thread allocation avoids lock contention

Rust for this part: `unsafe`, raw pointers, `std::alloc::{Layout, GlobalAlloc}`, Miri.

## 4. Resources and scheduling

- [ ] **Scheduling policies**: FIFO, priority, round robin, fair share, work stealing. Where: `src/scheduler.rs` has FIFO, skip-ahead and priority.
- [ ] **Trait objects for swappable policies**: one interface, several implementations. Where: `trait Scheduler`, `Box<dyn Scheduler>` in `src/pool.rs`.
- [ ] **Starvation and aging**: a job that is always passed over never runs, so waiting raises its priority. Where: `max_skips` in `SkipAhead`, `effective_priority` in `PriorityAging`.
- [ ] **Backfilling**: start a smaller job that fits while a big one waits for room. Where: `SkipAhead::pick`.
- [ ] **Fairness vs. throughput vs. latency trade-offs**. Where: `src/bin/scheduling.rs`.
- [ ] **Admission control**: refusing work you can't handle. Where: `try_submit_with` and `SubmitError` in `src/pool.rs` and `src/job.rs`.
- [ ] **Backpressure**: slowing producers down when queues grow. Where: the `space_free` wait in `WorkerPool::enqueue`.
- [ ] **Bounded vs. unbounded queues**: why an unbounded queue just moves the problem into memory. Where: `PoolConfig::queue_capacity`.
- [ ] **Resource reservation and budgets**: a job starts only if what it declared fits. Where: `reserved` and `memory_budget` in `worker_loop`.
- [ ] **Head-of-line blocking**: one big job at the front makes small jobs behind it wait. Where: the strict FIFO check in `worker_loop`.
- [ ] **Declared vs. actual usage**: reservations are promises, so check them. Where: `JobReport::exceeded_reservation`.
- [ ] **Resource accounting**: tracking CPU time and memory per job
- [ ] **cgroups v2 and the OOM killer**: Linux enforcing CPU and memory limits

## 5. Concurrency, deeper

- [ ] **Atomics and memory ordering**
- [ ] **False sharing**
- [ ] **Lock-free queues**: what they solve and what they cost

## 6. Running it as a service

- [ ] **Persistence**: SQLite, then PostgreSQL
- [ ] **Metrics**: Prometheus counters, gauges and histograms; Grafana dashboards
- [ ] **Profiling**: `perf`, flame graphs, `heaptrack`
