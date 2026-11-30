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
- [ ] **Free-list sharding (per-slab free lists)**: knowing when a whole slab is empty. Where: `src/memory/paged.rs`.
- [ ] **Giving memory back to the OS**: `madvise(MADV_DONTNEED)` on empty slabs, and why glibc keeps freed small blocks. Where: `PagedSizeClasses::deallocate`, `examples/memory_return.rs`.
- [ ] **Hysteresis**: keep a few empty slabs hot so free/alloc loops don't thrash. Where: `HOT_EMPTY_SLABS`.
- [ ] **Per-block headers vs. size classes**: why glibc used 84 MiB for 61 MiB of blocks. Where: `examples/memory_return.rs`.
- [ ] **One trait, many implementations**: compare allocators on identical input. Where: `RawAllocator` in `src/memory/allocator.rs`.
- [ ] **Reproducible workloads (seeded PRNG)**: the same seed gives the same trace. Where: `SplitMix64` and `Trace::generate` in `src/memory/trace.rs`.
- [ ] **CPU caches**: cache lines, locality, the memory hierarchy
- [ ] **Allocator designs**: bump/arena, free list, size classes, slab, buddy
- [ ] **Thread-local caches**: why per-thread allocation avoids lock contention. Where: `ThreadCache` in `src/memory/thread_cache.rs`.
- [ ] **Writing a `#[global_allocator]`**: it must never allocate, panic or unwind; `const` thread-locals; why no thread-exit destructor. Where: `src/memory/global.rs`.
- [ ] **Compile-time configuration (Cargo features, `cfg!`)**: choose the global allocator per build. Where: `thread-cache-alloc` in `Cargo.toml`, `src/lib.rs`.
- [ ] **In-place `realloc`**: growing within the same size class costs nothing. Where: `ThreadCachedAlloc::realloc`.
- [ ] **Tuning with measurements**: batch sizes trade memory for fewer lock trips. Where: `REFILL`/`MAX_LOCAL` in `src/memory/thread_cache.rs`, `benches/global_alloc.rs`.
- [ ] **Batching**: take or return many blocks per lock, not one. Where: `REFILL`, `MAX_LOCAL` and `SharedSizeClasses::take`/`give`.
- [ ] **Lock granularity**: one lock per size class, not one for everything. Where: `classes` in `SharedSizeClasses`.
- [ ] **Lock-free bump with atomics**: `fetch_add` gives each thread its own slab without a lock. Where: `SharedSizeClasses::new_slab`.
- [ ] **False sharing and cache-line padding**. Where: `CachePadded` (`#[repr(align(64))]`) in `src/memory/thread_cache.rs`.
- [ ] **`Send`/`Sync` by hand**: when `unsafe impl` is right, and using `PhantomData<*mut ()>` to forbid moving a cache to another thread. Where: `src/memory/thread_cache.rs`.
- [ ] **Scoped threads**: threads that borrow local data safely. Where: `thread::scope` in `benches/threads.rs` and `tests/concurrent.rs`.
- [ ] **Cross-thread frees**: freed on a different thread than allocated. Where: `blocks_freed_on_another_thread_are_reused` in `tests/concurrent.rs`.

Rust for this part: `unsafe`, raw pointers, `std::alloc::{Layout, GlobalAlloc}`, Miri.

## 4. Resources and scheduling

- [ ] **Work stealing**: per-worker deques, LIFO for the owner, FIFO for thieves, and why steals stay rare in fork-join work. Where: `src/exec/steal.rs`, `benches/steal.rs`.
- [ ] **Fork-join parallelism**: split work recursively into tasks that spawn tasks. Where: `sum` and `tree` in `benches/steal.rs`.
- [ ] **Lost wake-ups**: why `wait` and the last finishing task both hold the same mutex around the condition variable. Where: `Shared::run` and `StealPool::wait`.
- [ ] **Scheduling policies**: FIFO, priority, round robin, fair share, work stealing. Where: `src/exec/scheduler.rs` has FIFO, skip-ahead and priority.
- [ ] **Trait objects for swappable policies**: one interface, several implementations. Where: `trait Scheduler`, `Box<dyn Scheduler>` in `src/exec/pool.rs`.
- [ ] **Starvation and aging**: a job that is always passed over never runs, so waiting raises its priority. Where: `max_skips` in `SkipAhead`, `effective_priority` in `PriorityAging`.
- [ ] **Backfilling**: start a smaller job that fits while a big one waits for room. Where: `SkipAhead::pick`.
- [ ] **Big-O in practice**: an O(n) pick is fine at 10 jobs and 7,500× slower at 100,000. Where: `benches/scheduler.rs`.
- [ ] **Ordered maps (`BTreeMap`) as priority queues**: O(log n) insert and remove-first, plus in-order walks. Where: `PriorityAging` in `src/exec/scheduler.rs`.
- [ ] **Turning a time-dependent order into a fixed key (virtual time)**: why `submitted - priority·aging` never needs re-sorting. Where: `PriorityAging::key`.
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

- [ ] **Atomics and memory ordering**: `Relaxed` for tickets, `Release`/`Acquire` to hand data from one thread to another. Where: `push`/`pop` in `src/sync/ring.rs`.
- [ ] **Compare-and-swap (CAS) loops**: try, and if another thread got there first, retry with what it left. Where: `compare_exchange_weak` in `src/sync/ring.rs`.
- [ ] **False sharing**: separate variables on one cache line slow each other down. Where: `CachePadded` in `src/sync/mod.rs`, `benches/false_sharing.rs`.
- [ ] **Lock-free queues**: what they solve and what they cost. Where: `RingQueue` in `src/sync/ring.rs`, `benches/queues.rs`.
- [ ] **Lock-free vs. wait-free**: some thread always progresses, but a given thread may retry. Where: the module comment in `src/sync/ring.rs`.
- [ ] **`UnsafeCell` and `MaybeUninit`**: shared mutable slots and memory that isn't a value yet. Where: `Slot` in `src/sync/ring.rs`.
- [ ] **Wrap-around arithmetic**: counters that overflow without breaking comparisons. Where: `wrapping_sub` in `src/sync/ring.rs` and its wrap-around test.
- [ ] **Testing concurrent code**: stress tests that check exactly-once delivery and ordering. Where: `tests/ring.rs`.
- [ ] **Model checking with loom**: run a small test under every interleaving and check memory ordering; why a stress test on x86 can pass with a missing `Release` while loom fails at once. Where: `tests/loom_ring.rs`, `prim` in `src/sync/mod.rs`.
- [ ] **Keeping state spaces small**: tiny models, preemption bounds, no spinning waits. Where: `model` and the comment in `two_consumers_never_get_the_same_value`.
- [ ] **Conditional compilation (`cfg`) for test-only instrumentation**: same code, swapped primitives. Where: `--cfg rae_loom`, `src/sync/mod.rs`.

## 6. Running it as a service

- [ ] **Persistence**: SQLite, then PostgreSQL. Where: `src/store/`.
- [ ] **Embedded vs. server databases**: SQLite is a library and a file; PostgreSQL is a separate process you connect to. Where: `src/store/sqlite.rs` vs. `src/store/postgres.rs`.
- [ ] **One trait, two backends, one test suite**. Where: `HistoryStore` in `src/store/mod.rs`, `tests/common/mod.rs`.
- [ ] **Schema migrations**: numbered, append-only. SQLite tracks them with `PRAGMA user_version`, PostgreSQL with a `schema_migrations` table. Where: `MIGRATIONS` in both store files.
- [ ] **Transactions and atomicity**: a batch is saved completely or not at all. Where: `record` in both stores, test `a_failed_batch_leaves_nothing_behind`.
- [ ] **Why batching writes matters**: SQLite pays a disk wait per commit, PostgreSQL a network round trip per statement. Where: `record_without_transaction`, `record_row_by_row`, `examples/history.rs`.
- [ ] **Sending a batch as arrays (`UNNEST`)**: many rows in one statement. Where: `PgStore::record`.
- [ ] **Parameterized queries and SQL injection**, and why identifiers (schema names) can't be parameters. Where: `$1`/`?1` placeholders, the schema-name check in `PgStore::connect`.
- [ ] **Advisory locks**: making concurrent programs take turns at startup. Where: `pg_advisory_xact_lock` in `PgStore::connect`.
- [ ] **Schemas as namespaces**: isolated tables per test. Where: `search_path` in `PgStore::connect`, `tests/postgres.rs`.
- [ ] **Indexes, primary keys, `GROUP BY`, `LEFT JOIN`, `FILTER`**. Where: the schemas and `stats_by_name`, `runs`.
- [ ] **WAL journal mode and `synchronous`**: durability vs. speed. Where: `SqliteStore::open`.
- [ ] **Durable job queues and job states**: queued, running, done, failed. Where: `src/store/queue.rs`.
- [ ] **Atomic claiming**: `BEGIN IMMEDIATE` plus `UPDATE ... RETURNING`, so two runners never get the same job. Where: `DurableQueue::claim_for`, test `concurrent_runners_never_claim_the_same_job`.
- [ ] **Crash recovery and liveness checks**: `kill(pid, 0)`, and why reused process ids make it imperfect. Where: `DurableQueue::recover`, `process_alive`.
- [ ] **At-least-once execution and idempotency**: why a job can run twice, and why jobs must tolerate it. Where: `examples/durable.rs`.
- [ ] **Retries with a maximum number of attempts**. Where: `DurableQueue::complete`.
- [ ] **Connection pooling**: why connecting per query is slow and one shared connection serialises everything; sizing a pool. Where: `src/store/pg_pool.rs`, `benches/pg_pool.rs`.
- [ ] **RAII guards**: a borrowed connection goes back to the pool when it goes out of scope. Where: `PooledClient` and its `Drop`.
- [ ] **Not holding a lock during slow work**: reserve a slot under the lock, connect outside it. Where: `PgPool::get`.
- [ ] **Detecting and replacing broken connections**. Where: `is_closed` checks in `PgPool`, test `a_broken_connection_is_replaced`.
- [ ] **`FOR UPDATE SKIP LOCKED`**: many runners pulling from one table without waiting for each other. Where: `PgQueue::claim` in `src/store/pg_queue.rs`.
- [ ] **Leases and heartbeats**: ownership that expires unless renewed, for runners on other machines. Where: `lease_until`, `PgQueue::heartbeat`, `run_queue`.
- [ ] **Fencing**: a runner that lost its lease can't overwrite the new owner's result. Where: `WHERE runner = $2` in `PgQueue::complete`, test `a_runner_that_lost_its_lease_cannot_complete_the_job`.
- [ ] **Scaling out**: several service instances on one shared queue; when one dies, the others take its jobs once its leases expire. Where: `Backend::Postgres` in `src/service.rs`, test `two_services_share_one_postgres_queue`.
- [ ] **Recovery must be continuous, not only at startup**: a runner keeps looking for jobs abandoned by runners that die later. Where: `recover_every` in `serve_queue`, test `a_running_runner_recovers_jobs_of_a_runner_that_dies_later`.
- [ ] **Slow vs. dead is undecidable from outside**: why leases trade correctness for availability. Where: the module comment in `src/store/pg_queue.rs`.
- [ ] **Metrics**: Prometheus counters, gauges and histograms; Grafana dashboards. Where: `src/measure/metrics.rs`.
- [ ] **Counter vs. gauge vs. histogram**: what each one can answer, and why a counter is graphed as a rate. Where: `Metrics` in `src/measure/metrics.rs`.
- [ ] **Cumulative histogram buckets**: `le` means "at most", and `+Inf` equals the count. Where: `Histogram::render`.
- [ ] **The Prometheus text format and scraping (pull, not push)**. Where: `MetricsHandle::render` in `src/exec/pool.rs`.
- [ ] **HTTP/1.1 by hand**: request line, headers, the blank line, `Content-Length`. Where: `handle` in `src/measure/http.rs`.
- [ ] **TCP sockets with `std::net`**: bind, accept, non-blocking accept for a clean shutdown. Where: `MetricsServer::start`.
- [ ] **PromQL basics**: `rate()` turns a counter into "per second"; `histogram_quantile()` estimates P95 from buckets; `sum by (label)`. Where: `monitoring/grafana/dashboards/runtime.json`.
- [ ] **Scrape interval vs. rate window**: why `rate(...[30s])` needs several scrapes inside the window. Where: `monitoring/prometheus.yml` (2 s) and the dashboard (30 s).
- [ ] **Provisioning**: Grafana data sources and dashboards defined as files, not clicked together. Where: `monitoring/grafana/provisioning/`.
- [ ] **Containers and host networking**: why `--network host` lets Prometheus reach `127.0.0.1:9898`. Where: `scripts/monitoring.sh`.
- [ ] **Lock-free counters (relaxed atomics)**: why `Ordering::Relaxed` is enough for independent counters. Where: `worker_loop` in `src/exec/pool.rs`.
- [ ] **Composing a service**: API, durable queue, workers and history as one process. Where: `src/service.rs`, `src/bin/raed.rs`.
- [ ] **REST-style JSON APIs**: methods, paths, status codes (201, 400, 404, 405, 503), validating input. Where: `route` and `submit` in `src/service.rs`.
- [ ] **Serialization with serde**: deriving JSON conversion, rejecting unknown fields. Where: `SubmitJob`, `JobView` in `src/service.rs`.
- [ ] **HTTP request bodies**: `Content-Length` and reading exactly that many bytes. Where: `serve` in `src/measure/http.rs`.
- [ ] **Graceful shutdown**: stop accepting, drain in-flight work, keep the rest for next start. Where: `Service::stop`/`wait`, `serve_queue`, test `stopping_lets_running_jobs_finish_and_keeps_queued_ones`.
- [ ] **Cancellation as a request, not an order**: the API only flags a running job; the runner that owns it (maybe on another machine) notices and kills it. Where: `cancel` and `cancel_requested` in `src/store/queue.rs` and `src/store/pg_queue.rs`, the cancel check in `serve_queue`.
- [ ] **Cooperative cancellation with a shared flag**: an `Arc<AtomicBool>` the waiting thread checks while the child runs. Where: `run_process_cancellable` in `src/isolation/process.rs`, `WorkerPool::cancel`.
- [ ] **Races between cancel, claim and complete**: one `UPDATE` decides queued vs. running; a job that succeeds before the kill stays `done`; a cancelled job is never retried or recovered. Where: the `CASE` expressions in `complete`, `recover`, `cancel`; tests `a_cancelled_running_job_ends_cancelled_and_is_not_retried`, `a_cancelled_job_of_a_dead_runner_is_not_put_back`.
- [ ] **Schema migrations that change a constraint**: PostgreSQL alters it in place; SQLite needs a table rebuild (create, copy, drop, rename). Where: migration 2 in both queue files, test `an_old_queue_file_is_upgraded_and_keeps_its_jobs`.
- [ ] **HTTP 202 Accepted and 409 Conflict**: "accepted, will happen soon" vs. "too late, already finished". Where: `cancel` in `src/service.rs`.
- [ ] **A web front end with no framework**: `fetch`, building DOM nodes, polling, and why the page is compiled into the binary (`include_str!`). Where: `src/ui.html`, `GET /` in `src/service.rs`.
- [ ] **Never inserting data as HTML (XSS)**: job names become text nodes, so `<img onerror=...>` shows as text instead of running. Where: `el()` in `src/ui.html`.
- [ ] **Cross-site requests to localhost (CSRF) and CORS preflights**: why any web site could submit jobs to `127.0.0.1` with a text/plain POST, and why requiring JSON stops it. Where: the 415 rule in `route`, `Request::is_json`, test `the_web_page_is_served_and_other_sites_cannot_submit_jobs`.
- [ ] **Polling vs. pushing updates** (polling, Server-Sent Events, WebSockets), and pausing when the tab is hidden. Where: `refresh` and `setInterval` in `src/ui.html`.
- [ ] **CSS grid `1fr` vs. `minmax(0, 1fr)`**: why a wide table pushed the page wider than a phone screen. Where: `main` in `src/ui.html`.
- [ ] **Lost wake-ups hidden by tests**: a test that always ends with `shutdown()` (which wakes everyone) can't see a missing `notify_one`. Where: test `a_job_submitted_to_idle_workers_runs_before_shutdown` in `tests/pool.rs`.
- [ ] **Bearer tokens**: `Authorization: Bearer <token>`, 401 vs 403, and which routes stay open. Where: `check_access` in `src/service.rs`, test `a_token_protects_the_job_api`.
- [ ] **Constant-time comparison**: why comparing secrets byte by byte with an early exit leaks them through timing. Where: `same_bytes` in `src/service.rs`.
- [ ] **DNS rebinding and the `Host` header**: how a web page can reach 127.0.0.1 under its own name, and why checking `Host` stops it. Where: `is_local_host`, test `without_a_token_only_requests_for_localhost_are_served`.
- [ ] **Secure defaults (fail closed)**: refusing to start in an unsafe setup instead of warning. Where: `check_exposure`, test `raed_refuses_to_listen_publicly_without_a_token`.
- [ ] **Secrets in the environment vs. the command line**: `ps` shows every process's arguments to every user. Where: `RAE_TOKEN` in `src/bin/raed.rs`.
- [ ] **Idempotency keys**: the client names a request so a retry after a timeout can't create a second job; 201 vs 200. Where: `submit` in `src/service.rs`, test `retrying_a_submission_with_an_idempotency_key_creates_one_job`.
- [ ] **Letting the database enforce uniqueness (`UNIQUE`, `ON CONFLICT DO NOTHING`)**: a check-then-insert in code races; a constraint can't. Where: `enqueue_keyed` and migration 3 in `src/store/queue.rs` and `src/store/pg_queue.rs`, tests `concurrent_submissions_with_one_key_create_one_job`.
- [ ] **Classifying outcomes honestly**: a cancelled job isn't a failure, and counting it as one hides real failures in the metrics. Where: `Outcome::Cancelled` in `src/exec/job.rs`, the classification in `worker_loop`, the metrics check in `jobs_can_be_cancelled_over_http_even_while_stopping`.
- [ ] **Delayed jobs**: store an earliest start time and filter on it when claiming. Where: `run_after` and migration 4 in both queue files, `EnqueueOptions`, test `a_delayed_job_is_not_claimed_before_its_time`.
- [ ] **One clock for many machines**: why the PostgreSQL queue computes start times with the database's `now()`, not each runner's clock. Where: `enqueue_with` in `src/store/pg_queue.rs`.
- [ ] **Polling without spinning**: a loop that finds nothing to do must sleep, or it burns a core on queries (measured: 2,050 ms of CPU in 2 s before the fix, 60 ms after). Where: the sleep at the end of `serve_queue`.
- [ ] **Default trait methods**: `enqueue` and `enqueue_keyed` are written once in the trait, on top of the one method each backend implements. Where: `trait JobQueue` in `src/store/queue.rs`.
- [ ] **Exponential backoff**: wait twice as long after each failure, with a cap, so a struggling dependency isn't hammered by retries. Where: `Backoff` and the `run_after` computation in `complete` (both queue files), test `a_failed_job_waits_longer_after_each_failure`.
- [ ] **Jitter and the thundering herd**: jobs that failed together must not all retry at the same instant. Where: the `id * 7919 + attempts * 104729` term in `complete`, test `jitter_spreads_jobs_that_failed_together`.
- [ ] **Builder-style options (`with_backoff`)**: add a setting without changing every constructor call. Where: `DurableQueue::with_backoff`, `PgQueue::with_backoff`.
- [ ] **Job dependencies as a graph (DAG)**: an edge table, a job is claimable only when every job it waits for is `done`. Where: `job_deps` (migration 5) and the `NOT EXISTS` in `claim`, test `a_job_runs_only_after_the_jobs_it_waits_for`.
- [ ] **Why no cycles can form**: a job may only wait for jobs that already exist (smaller ids). Where: the existence check in `submit`, `src/service.rs`.
- [ ] **Propagating failure through a chain**: a job waiting for a failed or cancelled one fails too, one link per claim. Where: `dependency_failed_sql` in `src/store/queue.rs`, test `a_job_waiting_for_a_failed_or_cancelled_job_fails_and_so_does_its_chain`.
- [ ] **Honest status vs. throughput (prefetching)**: claiming more jobs than workers keeps them busier but makes waiting jobs show "running"; measured cost of claiming exactly: ~1 ms idle per job per worker. Where: `in_flight` in `Service::start`, the "exactly one job may say running" check in `jobs_can_be_cancelled_over_http_even_while_stopping`.
- [ ] **Keeping the evidence**: a failure message ("exited with code 3") says *that* a job failed; its stderr says *why*. Store the last attempt's output, fenced like `complete`, and serve it separately from the list. Where: `record_output`/`output` in both queue files, `job_output` in `src/service.rs`, test `a_jobs_output_shows_why_it_failed`.
- [ ] **Keyset pagination vs. OFFSET**: "the next 50 after id 1234" stays fast and stable as rows are added; "skip 5,000, take 50" scans what it skips and shifts when new rows arrive. Where: `ListFilter` and `list` in both queue files, test `jobs_can_be_listed_by_state_and_page_by_page`.
- [ ] **Query strings and strict parameter parsing**: split the path at `?`, accept only known parameters, refuse the rest with 400. Where: `list_jobs` in `src/service.rs`, test `the_job_list_can_be_filtered_and_paged`.
- [ ] **Data retention**: a service that keeps everything forever eventually fills its disk; delete by age, but never what live work still needs. Where: `purge_finished` in both queue files, test `old_finished_jobs_are_deleted_but_not_those_a_waiting_job_needs`.
- [ ] **Database triggers**: let the database stamp `finished_at` on every path into a final state, instead of remembering it in each code path. Where: migration 7 in both queue files.
- [ ] **Data-modifying CTEs and when foreign keys are checked**: delete rows from two tables in one PostgreSQL statement. Where: `purge_finished` in `src/store/pg_queue.rs`.
- [ ] **Background maintenance threads**: a janitor that stops with the service. Where: `janitor` in `src/service.rs`, test `finished_jobs_are_deleted_after_the_retention_period`.
- [ ] **Priority without starvation, in SQL**: order by `queued_ms - priority × 30 s`, the same fixed-key trick as `PriorityAging`; an indexable expression. Where: `PRIORITY_STEP_MS` and migration 8 in `src/store/queue.rs`, tests `higher_priorities_are_claimed_first`, `a_low_priority_job_that_waited_long_enough_goes_before_a_new_high_one`.
- [ ] **What can be indexed**: PostgreSQL only indexes immutable expressions, and arithmetic on `TIMESTAMPTZ` depends on the time zone, so the time is stored as milliseconds. Where: migration 8 in `src/store/pg_queue.rs`.
- [ ] **Backpressure at the front door (load shedding)**: an unbounded queue hides overload until every job waits for hours; refusing early with 503 and `Retry-After` tells clients to slow down while they still can. The service-level version of the pool's bounded queue. Where: `max_queued` and `submit` in `src/service.rs`, `Response::retry_after` in `src/measure/http.rs`, test `a_full_queue_refuses_new_jobs_until_there_is_room`.
- [ ] **Soft vs. hard limits**: count-then-insert is not atomic, so requests arriving together can overshoot a little; a hard limit would need a lock or a counter row every submission fights over. Where: the comment on `max_queued`.
- [ ] **Retrying as a new record vs. rewriting the old one**: copying a failed job into a new row keeps the evidence (error, output, attempts) of the run that failed; `INSERT ... SELECT ... WHERE state IN (...)` copies and checks the state in one statement, so no other request can change the job in between. Where: `retry` in both queue files, `RetryOutcome`, tests `a_failed_job_can_be_retried_as_a_new_job`, `a_failed_job_can_be_retried_over_http`.
- [ ] **Every request that creates something should be safe to repeat**: retry is a POST that creates a job, so it takes an `Idempotency-Key` too (201, then 200 with the same id). Where: `retry_keyed` in both queue files, `idempotency_key` in `src/service.rs`, tests `a_repeated_retry_with_the_same_key_creates_one_job`, `a_retry_sent_twice_with_an_idempotency_key_creates_one_job`.
- [ ] **Every state-changing POST needs the CSRF rule**, not only the first one written: a new `POST /jobs/{id}/retry` would otherwise be triggerable from any web site with a form. Where: the `("POST", _)` 415 rule in `route`.
- [ ] **Slow clients (slowloris) and request deadlines**: a timeout on each read doesn't stop a client that sends one byte just before every timeout; a deadline for the whole request does (408). Where: `read_before` and `serve` in `src/measure/http.rs`, test `a_client_trickling_its_request_is_cut_off_at_the_deadline` in `tests/http_server.rs`.
- [ ] **A bounded pool of connection threads**: one thread per connection lets clients make unlimited threads; one thread for all lets one slow client stop everyone. A fixed number, a small backlog (`sync_channel`), and an immediate 503 beyond it. Where: `ServerLimits` and `HttpServer::start_with`, tests `a_stalled_client_does_not_block_other_requests`, `when_every_thread_is_busy_and_the_backlog_is_full_new_connections_get_503`.
- [ ] **Writes and packets**: `write!` on a socket sends each formatted piece as its own write; build the answer first and send it once. Where: `write_response` in `src/measure/http.rs`.
- [ ] **A background thread that dies silently**: the runner used to return on the first database error, so `raed` kept accepting jobs and never ran them again. A service loop logs, backs off (100 ms doubling to 5 s) and goes on; a batch run still returns the error. Where: `serve_queue` and `Runner::step` in `src/store/runner.rs`, tests `a_service_runner_waits_out_database_errors_and_loses_no_result`, `run_queue_still_returns_the_first_database_error` (a fake failing queue, `Flaky`, in `tests/durable.rs`).
- [ ] **Not losing results during an outage**: finished jobs wait in `unsaved` and are saved oldest first when the database is back; no new jobs are claimed meanwhile. Where: `take_finished`, `save_finished`.
- [ ] **Reconnecting**: a client notices a dead connection only when a query fails; the next use replaces it. Where: `PgQueue::client`, test `a_queue_reconnects_after_its_connection_is_cut` (`pg_terminate_backend`).
- [ ] **Health checks that check something**: "ok" only if the database answers, so a load balancer stops sending jobs to a `raed` that can't store them. Where: `GET /health` in `route`.
- [ ] **Gauges from the database**: the pool knows only its own process; jobs per state across every `raed` come from the queue, every state listed so no series disappears. Where: `with_queue_metrics` in `src/service.rs`, the last panel of `monitoring/grafana/dashboards/runtime.json`.
- [ ] **Defaults and ceilings (policy at the edge)**: a limit that only applies when the client volunteers one binds nobody; fill in a default, refuse more than the maximum, and check the configuration itself at startup. Where: `JobLimits::apply` and `JobLimits::check` in `src/service.rs`, test `service_wide_job_limits_fill_in_defaults_and_refuse_too_much`.
- [ ] **Measuring the API itself (RED: rate, errors, duration)**: requests per route and status, and a latency histogram. Label by route template (`/jobs/{id}`), never the raw path: each distinct label set is a separate time series, so ids would grow without end (cardinality). Where: `HttpMetrics` in `src/measure/metrics.rs`, `route_of` in `src/service.rs`, the `raed_http_requests_total` lines checked in `jobs_submitted_over_http_run_and_are_recorded`.
- [ ] **Concurrency limits per resource (semaphores across machines)**: "at most N jobs of group G at once" is a counting semaphore. Who sets N matters: the operator (`--group`), not the client. Where: `GroupLimits`, `admit`, `room` in `src/store/queue.rs`, tests `a_group_never_runs_more_jobs_than_its_limit`, `jobs_in_a_group_take_turns`.
- [ ] **Head-of-line blocking**: if a full group's waiting jobs could fill every candidate slot, nothing else would ever be claimed; only groups with room are candidates. Where: the `json_each` / `= ANY` filter in both `claim`s, test `a_full_group_does_not_block_jobs_behind_it`.
- [ ] **Check-then-act across processes, and advisory locks**: two runners can both count "one slot left" and both take it. SQLite runs one claim at a time; PostgreSQL takes `pg_advisory_xact_lock` per group (sorted, so no deadlock), counts again, then admits. Measured: without the lock, 10–12 jobs of a group of 2 at once; with it, never more than 2. Where: `PgQueue::claim`, test `runners_racing_for_one_group_never_exceed_its_limit`.
- [ ] **Lock ordering against deadlocks**: two transactions that each need locks A and B never wait for each other in a cycle if both take them in the same order. Where: `batch_groups.sort()` in `PgQueue::claim`.
- [ ] **Measuring honestly: isolate, repeat, interleave**: one end-to-end run (process start-up included) said a change cost 12 %; the queue measured alone, each case run 3 times interleaved, showed no difference. Measure the part you changed, more than once, and let warm-up and noise hit every case alike. Where: `benches/claim.rs`.
- [ ] **Latency-bound vs. work-bound**: PostgreSQL does ~200 jobs/s here not because its queries are slow but because each round trip costs ~3 ms (WSL2 to Docker); fewer round trips per job (batching) is what would help. Where: `benches/claim.rs`, `benches/pg_pool.rs`.
- [ ] **Polling with backoff plus a wake-up**: an idle loop that asks the database every 20 ms costs it ~90 transactions/s for nothing. Wait longer each empty look (up to 320 ms), and let the thing that creates work wake the loop at once (a `Condvar` with a flag, so a wake-up that comes early isn't lost). Measured: 90 → 6 transactions/s idle; a job submitted to an idle `raed` still starts at once. Where: `Wake` and `serve_queue_with` in `src/store/runner.rs`, `wake_on_new_job` in `src/service.rs`, test `an_idle_raed_starts_a_new_job_at_once`.
- [ ] **Data-modifying `WITH` in PostgreSQL**: two `UPDATE`s in one statement, one round trip; both see the same snapshot. Where: the no-group `claim` in `src/store/pg_queue.rs` (132 → 90 transactions/s idle).
- [ ] **Tests that can't tell**: a timing test is only worth something if it fails without the fix. The first version of the wake test missed by 5 ms, because a fixed pause always landed at the same point of the runner's cycle; checked by disabling the fix (`~/rae/history/wake_proof.sh`).
- [ ] **Scheduling across machines without a leader**: every raed looks for due runs; a UNIQUE idempotency key per run (`schedule:{id}:{due}`) makes the database keep one, and a conditional `UPDATE` records it. Missed runs collapse into the latest. Where: `scheduler`, `queue_run` in `src/service.rs`; `due_schedules`, `advance_schedule` in both queue files.
- [ ] **Testing a race directly**: two raeds rarely look at the same instant, so an end-to-end test passed even with the key removed; a test that builds the race (both read "due" before either records it) fails 3 of 3 without the key. Where: `two_runners_that_both_see_a_due_run_queue_it_once` in `src/service.rs`, `~/rae/history/schedule_key_proof.sh`.
- [ ] **One validation path**: `prepare` holds every check a job goes through, used by `POST /jobs`, by `POST /schedules`, and at every scheduled run (so runs follow the limits in force then). Where: `prepare` in `src/service.rs`.
- [ ] **Resource-aware admission (bin packing)**: start a job only if its expected CPU and memory fit in what is free; the worker count becomes a ceiling. Measured: as safe as 4 fixed workers (0 OOM kills) and about 20 % faster. Where: `Admission::fits` in `src/exec/admission.rs`, `claim_fitting` in both queue files, `scripts/machine.sh`.
- [ ] **Predicting from history, asymmetrically**: CPU as a high percentile (underestimating only slows jobs), memory as the maximum seen (underestimating gets a job killed); of a never-seen name, one job at a time runs until one is measured. Where: `Estimator`, the probe in `Admission::fits`.
- [ ] **Keeping the books exact**: each admitted job remembers what it was charged and gives exactly that back; recomputing at the end lets the totals drift when a prediction changes. Where: `Charge` in `src/exec/admission.rs`, test `a_job_gives_back_what_it_was_charged_even_if_the_prediction_changed`.
- [ ] **cgroup v2 limits and PSI**: `cpu.max`, `memory.max`, `memory.current`, `memory.pressure` (stall share from the growth of `total`, not the lagging `avg10`); the tightest limit of a cgroup and its parents. Where: `Budget::from_cgroups`, `CgroupGauge`.
- [ ] **A safety net that didn't help (and saying so)**: the memory brake made no difference on a workload with unpredictable memory, because without swap the OOM killer acts before pressure shows. Kept, not oversold. Where: README, commit "Admission watches real memory…".
- [ ] **systemd's OOM policy**: by default a unit whose process is OOM-killed is stopped whole; on an overloaded fixed-worker run that killed `raed` itself, 3 of 3. Where: `OOM_POLICY` in `scripts/machine.sh`.
- [ ] **Chaos testing**: break the system on purpose (`kill -9`, freeze with `SIGSTOP`, restart the database) at random, seeded moments, then check invariants from evidence the system didn't write itself (job logs, `/proc`). Where: `examples/chaos.rs`.
- [ ] **Orphans and `PR_SET_PDEATHSIG`**: a child doesn't die with its parent; after `kill -9 raed` its jobs ran on while other `raed`s ran them again (4 copies of a group-of-2 job). Ask the kernel to kill the child when the parent dies, and check `getppid` in case it already did. Where: `pre_exec` in `src/isolation/process.rs`, `tests/orphans.rs`.
- [ ] **Fencing vs. losing real work**: a runner that lost its lease used to be ignored even when nobody had taken the job over, so a job could succeed three times and end `failed`. Accept the late success only if the job is still unowned and nobody asked to cancel it. Where: the second `UPDATE` in `complete` (both queue files), test `a_late_success_counts_if_nobody_took_the_job_over`.
- [ ] **Model-based testing**: run random histories of operations against the real queue and a tiny model of the rules, compare after every step; plant bugs to prove the test can see them. Where: `random_histories_match_a_simple_model` in `tests/durable.rs`, `tests/pg_queue.rs` (SplitMix64, no new crate).
- [ ] **Comparing against the standard tool**: GNU `parallel -j 8` lost 4 jobs to the OOM killer where `raed --aware` lost none; `--memfree` reads `/proc/meminfo`, which doesn't know about cgroups. Where: `scripts/machine_parallel.sh`.
- [ ] **Load testing and profiling**: many clients, a latency distribution (median, P99), and `perf` to see where time goes. A 10 ms nap in the accept loop was the cap; `poll()` waits for a connection instead. Where: `examples/load.rs`, `scripts/load.sh`, `wait_for_connection` in `src/measure/http.rs`.
- [ ] **Round trips and commits are the cost**: on PostgreSQL a submit went 118 → ~1,000/s by sending one statement (a data-modifying CTE for job + dependencies) through a pool; end to end 43 → ~180 jobs/s by saving a batch of results in one commit and writing history from its own thread. Where: `enqueue_with`, `complete_many` in `src/store/pg_queue.rs`, `write_history` in `src/service.rs`.
- [ ] **`LISTEN`/`NOTIFY`, and what it costs**: a transaction that notifies takes a lock that serializes its commit with every other notifying one, each waiting for its own disk flush; NOTIFY from a separate thread, once per 5 ms batch, outside job commits. Where: `Announcer` and `PgQueue::listen` in `src/store/pg_queue.rs`, test `a_job_queued_by_another_raed_wakes_an_idle_one_at_once`.
- [ ] **SQLite checkpoints and tail latency**: the write-ahead log is copied back into the database inside whichever commit crosses ~4 MB, holding the lock; that is the 30–96 ms P99. Three background designs were measured and dropped. Where: `~/rae/history/checkpoint_experiment.patch`, README honest limits.
- [ ] **Signal handlers**: only async-signal-safe work (an atomic store) inside them. Where: `stop_on_signals` in `src/service.rs`.
- [ ] **Profiling**: `perf`, flame graphs, `heaptrack`
