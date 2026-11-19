# What to understand

These are the main concepts behind this runtime, in the order the code uses them.
Tick each one when you can explain it without notes.
"Where" points to the code that depends on it.

## 1. Running jobs in parallel (now)

- [ ] **Processes vs. threads**: separate memory vs. shared memory. Where: `src/exec/pool.rs`, where every worker is a thread in one process.
- [ ] **CPU cores and context switches**: why a pool has about one worker per core, not one thread per job. Where: `WorkerPool::new`.
- [ ] **Race conditions and mutexes**: why the shared queue is behind a `Mutex`. Where: `Shared.state`.
- [ ] **Condition variables**: how idle workers sleep until a job arrives, without spinning. Where: `Shared.job_ready`, `worker_loop`.
- [ ] **Deadlocks and lock contention**: why the lock is released *before* a job runs. Where: the inner block in `worker_loop`.
- [ ] **Message passing (channels)**: how workers send results back without sharing memory. Where: `mpsc::channel` in `WorkerPool::new`.
- [ ] **Graceful shutdown**: finish queued work, then stop the threads. Where: `WorkerPool::shutdown`.
- [ ] **Failure isolation**: one job crashing must not kill a worker. Where: `catch_unwind` in `worker_loop`.
- [ ] **Queueing time vs. run time**: how long a job waited vs. how long it ran. Where: `JobReport.waited` and `JobReport.ran`.
- [ ] **CPU-bound vs. I/O-bound work**: what each kind of job does with a core. Where: `benches/scaling.rs`.

Rust for this part: closures, `FnOnce`, `Send`/`'static`, `Box<dyn ...>`, `Arc`, `Mutex`, `Condvar`, `mpsc`, `Drop`, panics and `catch_unwind`.

## 2. Measuring (next)

- [ ] **Throughput vs. latency**. Where: `Summary` in `src/measure/stats.rs`.
- [ ] **Percentiles (P50/P95/P99) and tail latency**. Where: `nearest_rank` and `Percentiles` in `src/measure/stats.rs`.
- [ ] **Benchmark method**: warm-up, repeat runs, variance, release builds. Where: `benches/scaling.rs` (warm-up only for now).
- [ ] **Amdahl's law and scaling limits**: why adding workers stops helping. Where: `benches/scaling.rs`.
- [ ] **Little's Law**: average jobs in the system = arrival rate × average time each job spends in the system

## 3. Memory (allocator sprints)

- [ ] **Wall time vs. CPU time**: a sleeping thread uses wall time but no CPU time. Where: `thread_cpu_time` in `src/measure/resources.rs`.
- [ ] **System calls and `libc`**: how Rust calls Linux directly (`clock_gettime`). Where: `src/measure/resources.rs`.
- [ ] **The global allocator**: every `Vec`/`Box`/`String` goes through it, and you can replace it. Where: `TrackingAllocator` in `src/measure/resources.rs`, registered in `src/lib.rs`.
- [ ] **Thread-local storage**: per-thread counters with no locking. Where: `thread_local!` in `src/measure/resources.rs`.
- [ ] **Allocated vs. peak vs. retained (leaks)**. Where: `Usage` in `src/measure/resources.rs`.
- [ ] **Stack vs. heap**
- [ ] **Virtual memory, pages, page faults, TLB**. Where: `examples/arena.rs` part 1 reserves 1 GiB and RSS doesn't move until pages are touched.
- [ ] **Reserved vs. resident memory (RSS)**. Where: `rss()` in `examples/arena.rs`, which reads `/proc/self/statm`.
- [ ] **System calls for memory**: `mmap`, `munmap`, `madvise`, `brk`. Where: `mod os` in `src/memory/arena.rs`.
- [ ] **Alignment and padding**. Where: `checked_next_multiple_of(layout.align())` in `Arena::try_alloc_layout`.
- [ ] **Bump / arena allocation**: allocate by moving a pointer, free everything at once. Where: `src/memory/arena.rs`.
- [ ] **Lifetimes as a safety tool**: `&self` borrows plus `reset(&mut self)` make use-after-reset a compile error. Where: `Arena::alloc` and `Arena::reset`.
- [ ] **`unsafe` contracts**: every `unsafe` block states why it is sound in a `// SAFETY:` comment. Where: `src/memory/arena.rs`.
- [ ] **Miri**: runs `unsafe` code in an interpreter that catches undefined behaviour. Where: the `cfg(miri)` fallback in `src/memory/arena.rs`.
- [ ] **Fragmentation**: internal vs. external. Where: `internal_fragmentation` in `src/memory/size_class.rs`.
- [ ] **Free lists (intrusive)**: a free block stores the link to the next free block inside itself. Where: `FreeBlock` in `src/memory/size_class.rs`.
- [ ] **Size classes / segregated fits**: round up to a few sizes, keep one free list per size. Where: `class_index` in `src/memory/size_class.rs`.
- [ ] **Slabs**: carve one big chunk into equal blocks. Where: `SizeClassAllocator::refill`.
- [ ] **One trait, many implementations**: compare allocators on identical input. Where: `RawAllocator` in `src/memory/allocator.rs`.
- [ ] **Reproducible workloads (seeded PRNG)**: the same seed gives the same trace. Where: `SplitMix64` and `Trace::generate` in `src/memory/trace.rs`.
- [ ] **CPU caches**: cache lines, locality, the memory hierarchy
- [ ] **Allocator designs**: bump/arena, free list, size classes, slab, buddy
- [ ] **Thread-local caches**: why per-thread allocation avoids lock contention. Where: `ThreadCache` in `src/memory/thread_cache.rs`.
- [ ] **Batching**: take or return many blocks per lock, not one. Where: `REFILL`, `MAX_LOCAL` and `SharedSizeClasses::take`/`give`.
- [ ] **Lock granularity**: one lock per size class, not one for everything. Where: `classes` in `SharedSizeClasses`.
- [ ] **Lock-free bump with atomics**: `fetch_add` gives each thread its own slab without a lock. Where: `SharedSizeClasses::new_slab`.
- [ ] **False sharing and cache-line padding**. Where: `CachePadded` (`#[repr(align(64))]`) in `src/memory/thread_cache.rs`.
- [ ] **`Send`/`Sync` by hand**: when `unsafe impl` is right, and using `PhantomData<*mut ()>` to forbid moving a cache to another thread. Where: `src/memory/thread_cache.rs`.
- [ ] **Scoped threads**: threads that borrow local data safely. Where: `thread::scope` in `benches/threads.rs` and `tests/concurrent.rs`.
- [ ] **Cross-thread frees**: freed on a different thread than allocated. Where: `blocks_freed_on_another_thread_are_reused` in `tests/concurrent.rs`.

Rust for this part: `unsafe`, raw pointers, `std::alloc::{Layout, GlobalAlloc}`, Miri.

## 4. Resources and scheduling

- [ ] **Scheduling policies**: FIFO, priority, round robin, fair share, work stealing. Where: `src/exec/scheduler.rs` has FIFO, skip-ahead and priority.
- [ ] **Trait objects for swappable policies**: one interface, several implementations. Where: `trait Scheduler`, `Box<dyn Scheduler>` in `src/exec/pool.rs`.
- [ ] **Starvation and aging**: a job that is always passed over never runs, so waiting raises its priority. Where: `max_skips` in `SkipAhead`, `effective_priority` in `PriorityAging`.
- [ ] **Backfilling**: start a smaller job that fits while a big one waits for room. Where: `SkipAhead::pick`.
- [ ] **Fairness vs. throughput vs. latency trade-offs**. Where: `examples/scheduling.rs`.
- [ ] **Admission control**: refusing work you can't handle. Where: `try_submit_with` and `SubmitError` in `src/exec/pool.rs` and `src/exec/job.rs`.
- [ ] **Backpressure**: slowing producers down when queues grow. Where: the `space_free` wait in `WorkerPool::enqueue`.
- [ ] **Bounded vs. unbounded queues**: why an unbounded queue just moves the problem into memory. Where: `PoolConfig::queue_capacity`.
- [ ] **Resource reservation and budgets**: a job starts only if what it declared fits. Where: `reserved` and `memory_budget` in `worker_loop`.
- [ ] **Head-of-line blocking**: one big job at the front makes small jobs behind it wait. Where: the strict FIFO check in `worker_loop`.
- [ ] **Declared vs. actual usage**: reservations are promises, so check them. Where: `JobReport::exceeded_reservation`.
- [ ] **Resource accounting**: tracking CPU time and memory per job
- [ ] **Process isolation**: a child process has its own memory, so it can be limited and killed without hurting the runtime. Where: `src/isolation/process.rs`.
- [ ] **`fork`/`exec` and `pre_exec`**: code that runs in the child before the new program starts, and why it must be async-signal-safe. Where: `run_process`.
- [ ] **Resource limits (`setrlimit`)**: `RLIMIT_AS` (virtual memory) and `RLIMIT_CPU`. Where: `set_limit` in `src/isolation/process.rs`.
- [ ] **Signals**: `SIGKILL`, `SIGXCPU`, `SIGABRT`, and what each one means here. Where: `ExitKind::Signaled`.
- [ ] **Reaping children and `wait4`**: exit status plus the child's CPU time and peak RSS. Where: the wait loop in `run_process`.
- [ ] **Pipes and deadlock**: read the child's output while it runs, or a full pipe blocks it forever. Where: `drain` in `src/isolation/process.rs`.
- [ ] **cgroups v2 and the OOM killer**: Linux enforcing CPU and memory limits on real RAM, not just address space. Where: `src/isolation/cgroup.rs`.
- [ ] **cgroup files**: `memory.max`, `memory.peak`, `memory.events`, `cpu.max`, `cpu.stat`, `pids.max`, `cgroup.procs`, `cgroup.kill`. Where: `Cgroups::create_job` and `JobCgroup::stats`.
- [ ] **Delegation**: why a normal user can only manage a subtree systemd hands over (`systemd-run --user --scope -p Delegate=yes`). Where: `setup` in `src/isolation/cgroup.rs`, `scripts/delegated.sh`.
- [ ] **The "no internal processes" rule**: why the runtime moves itself into `rae-procs` first. Where: `setup` in `src/isolation/cgroup.rs`.
- [ ] **Throttling vs. killing**: a CPU limit slows a job down, a memory limit ends it. Where: `tests/cgroups.rs`.
- [ ] **Process trees**: killing a parent doesn't kill its children; killing a cgroup does. Where: `a_timeout_kills_everything_the_job_started`.

## 5. Concurrency, deeper

- [ ] **Atomics and memory ordering**
- [ ] **False sharing**
- [ ] **Lock-free queues**: what they solve and what they cost

## 6. Running it as a service

- [ ] **Persistence**: SQLite, then PostgreSQL
- [ ] **Metrics**: Prometheus counters, gauges and histograms; Grafana dashboards
- [ ] **Profiling**: `perf`, flame graphs, `heaptrack`
