# runtime

A resource-aware execution runtime in Rust. You submit jobs; a worker pool
schedules them, measures the CPU time and memory each one uses, enforces
limits, and runs them either as threads or as isolated processes. It also
contains the memory allocators it was built to study.

Built on Linux (Ubuntu under WSL2). Concepts behind each part: [docs/LEARN.md](docs/LEARN.md).

## Layout

```
src/
  lib.rs           public API (everything important is re-exported here)
  main.rs          main demo: cargo run --release
  exec/            running jobs
    job.rs           Job, Requirements, Priority, JobReport, Outcome
    pool.rs          WorkerPool: workers, bounded queue, memory budget
    scheduler.rs     Scheduler trait: Fifo, SkipAhead, PriorityAging
  measure/         measuring jobs
    resources.rs     per-job CPU time and heap use (counting global allocator)
    stats.rs         throughput, P50/P95/P99
  memory/          allocators, all behind one trait
    allocator.rs     RawAllocator trait, system allocator
    arena.rs         mmap'd bump arena, per-worker scratch arena
    size_class.rs    size classes with free lists (single thread)
    thread_cache.rs  shared size classes with per-thread caches
    trace.rs         seeded allocation traces and replay
  isolation/       process jobs
    process.rs       child processes with rlimits and a timeout
    cgroup.rs        per-job cgroups: RAM, CPU share, process count
  bin/hog.rs       misbehaving program used by tests and examples
examples/          demos of one feature each
benches/           benchmarks
tests/             integration tests
scripts/           delegated.sh: run inside a cgroup systemd delegates to you
docs/LEARN.md      the concepts, with where each one lives in the code
```

## Run

```bash
cargo test                              # all tests (cgroup tests skip themselves)
./scripts/delegated.sh cargo test --test cgroups   # cgroup tests for real

cargo run --release                     # main demo
cargo run --release --example admission # backpressure, admission control, memory budget
cargo run --release --example scheduling
cargo run --release --example arena

cargo build --release                   # builds `hog`, needed by the next two
cargo run --release --example processes
cargo build --release --examples && ./scripts/delegated.sh ./target/release/examples/cgroups

cargo bench --bench scaling             # workers vs. CPU-bound and I/O-bound jobs
cargo bench --bench allocators          # glibc vs. arena vs. size classes
cargo bench --bench threads             # locked vs. thread-cached allocation
```
