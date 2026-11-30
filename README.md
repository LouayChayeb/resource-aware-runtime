# runtime

A resource-aware execution runtime in Rust, and `raed`, the service built on it. People hand it
jobs (programs to run); it decides when each one runs, watches what each one uses, stops the ones
that misbehave, and remembers everything, even through a crash. It also contains the memory
allocators it was built to study.

Built on Linux (Ubuntu under WSL2). Concepts behind each part: [docs/LEARN.md](docs/LEARN.md).

## What it promises

| Promise | How |
|---|---|
| **Use the machine fully, without overloading it** | A fixed pool of workers; a bounded queue that pushes back or refuses when full; a memory budget jobs reserve from; swappable schedulers (FIFO, skip-ahead, priority with aging); a work-stealing pool for jobs that spawn jobs; in `raed`, resource-aware admission (a job starts only if its learned CPU and memory needs fit), priorities without starvation, concurrency groups for scarce resources (`--group gpu=1`) and a queue limit that answers 503. |
| **One bad job never hurts the others** | Panics are caught per job; process jobs run under memory, CPU-time and wall-clock limits, optionally in their own cgroup, with service-wide defaults and ceilings; jobs can be cancelled; slow HTTP clients are cut off; the service needs a token to be exposed and only answers local requests without one. |
| **An accepted job is never lost** | Jobs are written to SQLite or PostgreSQL before `raed` answers; a crashed runner's jobs are recovered (and die with it, so they don't run on as orphans); on PostgreSQL several `raed`s share one queue with leases and fencing; a database outage is waited out, results kept until they can be saved; retries back off exponentially with jitter; idempotency keys make resubmitting safe. Checked by a chaos harness (killed, frozen and disconnected `raed`s) and by random histories against a model of the rules (see [How the promises are tested](#how-the-promises-are-tested)). |
| **Always know what happened** | Per-job CPU time, memory, wait and run time, and what each job printed; every attempt in a history database; live Prometheus metrics (jobs, queue states, API requests) and a Grafana dashboard; a web page showing every job's state. |

Jobs can also wait: for a start time (`delay_ms`) or for other jobs to succeed (`after`).

## What it looks like

The web page every `raed` serves (submit jobs, filter by state, cancel, retry, read a job's
output), in light and dark:

![raed's web page, light](docs/images/web-light.png)

<details>
<summary>Dark mode</summary>

![raed's web page, dark](docs/images/web-dark.png)

</details>

The Grafana dashboard of the three-`raed` stack (`docker compose up`) under 150 s of mixed load
(CPU burners, memory holders, sleepers, jobs in a group of 1, and one job in ten failing on
purpose), with `raed2` killed and restarted in the middle:

![Grafana dashboard under load](docs/images/grafana.png)

## How it works

### The parts

```mermaid
flowchart TB
    client["Client: curl or the web page"]
    graf["Grafana"] --> prom["Prometheus"]
    client -->|"HTTP + token"| http
    prom -->|"scrapes /metrics"| http
    subgraph raed["one raed process"]
        direction TB
        http["HTTP server<br/>8 threads, 5 s deadline"] --> api["API<br/>token, limits, queue limit"]
        sched["Scheduler thread<br/>recurring jobs"] --> api
        api -.->|wake| runner
        listen["Listener thread<br/>LISTEN"] -.->|wake| runner
        runner["Runner<br/>claim, heartbeat, recover, save"] <--> adm["Admission<br/>learned CPU + memory<br/>vs. cgroup budget"]
        runner --> pool["Worker pool"] --> procs["Job processes<br/>rlimits, cgroups, die with raed"]
        runner --> hist["History writer thread"]
    end
    api -->|"INSERT job"| db[("Queue<br/>SQLite or PostgreSQL")]
    runner <-->|"claim / complete"| db
    db -.->|"NOTIFY (PostgreSQL)"| listen
    hist -->|batches| hdb[("History")]
```

### A job's trip through two raeds sharing PostgreSQL

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as raed A
    participant DB as PostgreSQL
    participant B as raed B (idle)
    participant P as Job process
    C->>A: POST /jobs {name, program, args}
    A->>A: check token, limits, queue limit
    A->>DB: INSERT job and its dependencies (one statement)
    A-->>C: 201 {id}
    A->>DB: NOTIFY (one per 5 ms batch, outside the job's commit)
    DB-->>B: notification wakes B's runner
    B->>DB: claim (FOR UPDATE SKIP LOCKED), only jobs whose learned<br/>CPU and memory fit: running, runner = B, lease = now + 30 s
    B->>P: start the process (rlimits, cgroup, dies if B dies)
    loop every lease / 3
        B->>DB: heartbeat: lease = now + 30 s (only where runner = B)
    end
    P-->>B: exit code, CPU time, peak memory, output
    B->>DB: one transaction for this turn's results: done, or queued<br/>again with backoff, or failed (only where runner = B)
    B->>DB: history rows, batched by the history writer thread
```

### When a raed dies

```mermaid
sequenceDiagram
    participant B as raed B
    participant P as B's job
    participant DB as PostgreSQL
    participant C as raed C
    B->>DB: claim job 7 (lease 30 s)
    B->>P: start it
    Note over B,P: kill -9 raed B
    Note over P: killed too (PR_SET_PDEATHSIG),<br/>so it can't run twice at once
    Note over DB: no more heartbeats, the lease runs out
    C->>DB: recover (every lease / 3): job 7 queued again,<br/>"lease of B expired" (failed instead after 3 attempts)
    C->>DB: claim job 7
    C->>C: run it, save "done"
    Note over B,C: A raed that was only frozen and reports late: its success counts<br/>only if nobody took the job over (fencing + the late-success rule)
```

### A job's states

```mermaid
stateDiagram-v2
    [*] --> queued: submitted
    queued --> running: claimed
    running --> done: succeeded
    running --> queued: failed with tries left (backoff), or its runner's lease expired
    running --> failed: no tries left
    running --> cancelled: cancelled (process killed)
    queued --> cancelled: cancelled
    queued --> failed: a job it waits for failed
    done --> [*]
    failed --> [*]
    cancelled --> [*]
```

A finished job never changes again; `POST /jobs/{id}/retry` runs a failed or cancelled one as a
new job, so the old one keeps its error and output.

### Should this job start now? (`--aware`)

```mermaid
flowchart TD
    next["next waiting job, in queue order"] --> brake{"stalled?"}
    brake -- "yes: memory pressure (PSI),<br/>or room reserved for an older job" --> later["not now"]
    brake -- no --> seen{"name known?"}
    seen -- "no: never finished" --> probe{"one already<br/>measuring?"}
    probe -- yes --> later
    probe -- no --> run0["start it, charged nothing:<br/>it is measured"]
    seen -- yes --> need["needs = 95th percentile of cores,<br/>largest peak memory (last 20 runs)"]
    need --> fit{"fits?"}
    fit -- "yes: in free cores and memory<br/>(cgroup budget, 90 % of memory,<br/>never memory really in use)" --> run["start it, charge its needs"]
    fit -- no --> waited{"waited<br/>10 s?"}
    waited -- yes --> hold["reserve: nothing behind it<br/>starts until it fits"]
    waited -- no --> later
    run --> ends["it ends: give back exactly its charge,<br/>learn what it really used"]
    run0 --> ends
```

## Measured on this project

| What | Result |
|---|---|
| Priority scheduling decision, 100,000 jobs waiting | 7,576× faster with an ordered tree than with a scan |
| Work stealing vs. one shared queue (fork-join, 8 workers) | 2.7× faster |
| PostgreSQL, 8 threads: pool of 8 connections vs. one shared | 2,361 vs. 316 queries/s |
| Memory still held after freeing 64 MiB | 356 KiB (paged allocator) vs. 61–84 MiB (others, glibc) |
| This crate's allocator as the global allocator | about equal to glibc at 8 workers |
| A `Release` weakened to `Relaxed` in the lock-free queue | passed the stress test 3/3, caught at once by loom |
| Idle `raed` holding one delayed job, CPU over 2 s | 2,050 ms before the polling fix, 60 ms after |
| Idle `raed` on PostgreSQL, transactions per second it costs the database | 132 → 90 (claim in one round trip) → 6 (idle backoff + wake on submit); 8 with schedules and the NOTIFY listener |
| 6 runners racing for a concurrency group of 2 (PostgreSQL) | never more than 2; 10–12 at once without the advisory lock |
| PostgreSQL restarted under a running `raed` (12 jobs) | all done, one attempt each, no history record lost |
| Queue alone, claim 8 + complete each (`cargo bench --bench claim`) | SQLite ~2,600 jobs/s; PostgreSQL ~200 jobs/s (each complete is its own commit, which waits ~5 ms for the disk here); groups cost no measurable extra |
| Chaos: 3 `raed`s, 60 jobs, `kill -9` / freeze past the lease / PostgreSQL restart | every promise held (seeds 3–7, 11–13, 21–22, 41–42); before two fixes: 4 copies of a group-of-2 job alive at once, and 2–4 jobs "failed" after succeeding 3 times |
| Random histories against a model (`random_histories_match_a_simple_model`) | 300 on SQLite and 60 on PostgreSQL pass; all 4 planted bugs caught |
| Same 66 jobs, same 4-core 3 GiB cgroup: GNU `parallel` vs. `raed --aware` | `parallel -j 4` 30.5 s, 0 lost; `-j 8` 20.5 s, 4 lost (13 OOM kills); `-j 8 --memfree 1300M` 21.7 s, 4 lost; `raed --aware` 22.7–24.8 s, 0 lost |
| Submits, 8 clients (`scripts/load.sh`) | SQLite 565 → 1,594–2,861/s (median 10.3 → 1.5 ms); PostgreSQL 118–135 → 910–1,100/s |
| 2,000 `true` jobs end to end, 8 workers | SQLite ~353 jobs/s; PostgreSQL 43 → 166–197 jobs/s |

## Honest limits

- **At-least-once.** A job can run twice (its runner dies after the work, before recording it), so jobs should be safe to repeat.
- **No HTTPS.** The token travels in plain text; put `raed` behind a TLS reverse proxy (Caddy, nginx) to expose it.
- **Thread jobs can't be limited or killed** from outside; only process jobs get hard limits and cancellation.
- **SQLite means one machine.** Recovery there checks process ids, which the OS eventually reuses.
- **`raed` claims only as many jobs as it has workers**, so "running" is true; the price is about 1 ms of idle per job per worker.
- **The queue limit is soft**: submissions arriving at the same moment can each see room, so the queue can overshoot it, by at most 9 per `raed` (its 8 HTTP threads and its scheduler can each be between counting and inserting).
- **Groups are configured per `raed`.** Every `raed` sharing a PostgreSQL queue must get the same `--group` limits; a `raed` that doesn't know a group leaves its jobs alone.
- **Idle `raed`s look for work every 320 ms at most.** A job submitted to the same `raed` wakes it at once; on PostgreSQL one submitted through another `raed` wakes it within a few milliseconds (`LISTEN`/`NOTIFY`, announced in 5 ms batches); a delayed job coming due can start up to 320 ms late.
- **A frozen `raed` (not dead, just stopped past its lease) can't be told from a dead one.** Its jobs keep running while other `raed`s run them again, so a concurrency group can physically run over its limit until it wakes up. A killed `raed`'s jobs die with it (`PR_SET_PDEATHSIG`), but only the job's own process: programs a job starts itself can outlive it.
- **A job whose runner keeps dying is failed after its attempts** ("lease … expired"), on purpose, so a job that crashes `raed` can't loop forever. A late success from a runner that lost the job still counts if nobody took the job over.
- **SQLite's slowest 1 % of submits wait 30–96 ms**: SQLite's automatic checkpoint flushes to disk inside a commit, holding the queue's lock. Three background-checkpoint designs were tried and dropped (the log grew to 836 MiB, or one request stalled over 5 s, or no gain).
- **Schedules are fixed intervals**, in UTC: no cron syntax, no time zones or daylight-saving rules.
- **Admission predicts from the past.** A job that suddenly needs much more memory than any earlier run of its name can still be OOM-killed (then retried); the memory brake can't see it coming (without swap, pressure barely shows before the kill) and only stops new starts. Predictions live in memory: a restarted `raed` learns again. Jobs can't declare their needs yet.
- **Without `--aware`, "4 workers" means 4 jobs**, whatever they need.
- **A history write is retried once.** During a long outage of the history database, reports of jobs that finish are lost (the queue still records how each job ended).

## How the promises are tested

- **Chaos** (`examples/chaos.rs`): three real `raed`s share a PostgreSQL queue (2 s leases, a
  group limited to 2) while 60 jobs run; at random moments one is killed with `kill -9` and
  restarted, frozen past its lease, or the database is restarted. Each job logs its own start and
  end, and a sampler counts live job processes from `/proc`. Afterwards: no accepted job lost,
  every job in a final state, every `done` job really ran to its end, the group never over 2
  (unless a `raed` was frozen), no job process left alive. It found two bugs: jobs that outlived
  a killed `raed` (fixed with `PR_SET_PDEATHSIG`; `tests/orphans.rs`), and jobs that succeeded
  three times on frozen runners but ended `failed` (a late success now counts if nobody took the
  job over).
- **Random histories** (`random_histories_match_a_simple_model` in `tests/durable.rs` and
  `tests/pg_queue.rs`): random sequences of submit, claim, complete, cancel, crash and retry,
  checked after every step against a small model of the rules. Planted bugs are caught within a
  few seeds.
- **Every fix has a test that fails without it**, checked by breaking the fix on purpose
  (`orphans`, group locks, wake-ups, schedules' idempotency keys, late successes).

```bash
./scripts/postgres.sh up && cargo build --release
JOB_SECS=3 cargo run --release --example chaos -- all 1     # modes: kill, freeze, db, all; a seed
MODEL_SEEDS=300 cargo test --release --test durable random_histories
```

## Layout

```
src/
  lib.rs           public API (everything important is re-exported here)
  main.rs          main demo: cargo run --release
  exec/            running jobs
    admission.rs     resource-aware admission: learned needs, budget, memory brake
    job.rs           Job, Requirements, Priority, JobReport, Outcome
    pool.rs          WorkerPool: workers, bounded queue, memory budget
    scheduler.rs     Scheduler trait: Fifo, SkipAhead, PriorityAging (O(log n))
    steal.rs         StealPool: work-stealing executor for fork-join tasks
  measure/         measuring jobs
    resources.rs     per-job CPU time and heap use (counting global allocator)
    stats.rs         throughput, P50/P95/P99
    metrics.rs       live counters, gauges, histograms (Prometheus format)
    http.rs          tiny HTTP server: a few threads, request deadline, 503 when busy
  memory/          allocators, all behind one trait
    allocator.rs     RawAllocator trait, system allocator
    arena.rs         mmap'd bump arena, per-worker scratch arena
    size_class.rs    size classes with free lists (single thread)
    paged.rs         size classes with per-slab free lists: returns memory to the OS
    thread_cache.rs  shared size classes with per-thread caches
    global.rs        the thread-cached allocator as #[global_allocator] (feature)
    trace.rs         seeded allocation traces and replay
  isolation/       process jobs
    process.rs       child processes with rlimits and a timeout
    cgroup.rs        per-job cgroups: RAM, CPU share, process count
  store/           keeping results (job history), two backends, one trait
    mod.rs           HistoryStore trait, shared row types
    sqlite.rs        SQLite: a file, no server
    postgres.rs      PostgreSQL: a server, many concurrent writers
    pg_pool.rs       PostgreSQL connection pool (used by the history store and the queue)
    queue.rs         JobQueue trait; durable queue in SQLite: claims, retries, crash recovery,
                     cancellation, groups, schedules
    pg_queue.rs      durable queue in PostgreSQL: SKIP LOCKED, leases, fencing, advisory locks,
                     LISTEN/NOTIFY
    runner.rs        feeds any JobQueue into the worker pool: leases, admission, idle backoff,
                     database outages
  sync/            concurrency building blocks
    mod.rs           CachePadded: one value per cache line
    ring.rs          RingQueue: lock-free bounded multi-producer, multi-consumer queue
  service.rs       raed: HTTP job API + durable queue + pool + history, graceful shutdown
  ui.html          raed's web page (served at /, compiled in with include_str!)
  bin/raed.rs      the runtime daemon
  bin/hog.rs       misbehaving program used by tests and examples
docs/images/       screenshots used in this README
examples/          demos of one feature each; chaos.rs (chaos harness), load.rs (load test),
                   mixed_workload.rs (the workload for scripts/machine*.sh)
benches/           benchmarks
tests/             integration tests
scripts/           delegated.sh: run inside a cgroup systemd delegates to you
                   monitoring.sh: start/stop Prometheus and Grafana in Docker
                   postgres.sh: start/stop a local PostgreSQL in Docker
                   machine.sh, machine_compare.sh: raed on a small cgroup "machine", measured
                   machine_parallel.sh: the same jobs with GNU parallel
                   load.sh: load test (PERF=1: with a CPU profile)
                   compose_demo.sh: kill a raed of the compose.yaml stack under load
compose.yaml, Dockerfile   3 raeds + PostgreSQL + Prometheus + Grafana
monitoring/compose/        Prometheus and Grafana settings for compose.yaml
.github/workflows/ci.yml   fmt, clippy, the whole suite with PostgreSQL, loom, on every push
monitoring/        Prometheus config, Grafana data source and dashboard
docs/LEARN.md      the concepts, with where each one lives in the code
```

## Run the whole thing with one command

Three `raed`s on one PostgreSQL queue, each in a container limited to 2 cores and 1 GiB and
started with `--aware`, plus Prometheus and Grafana (`compose.yaml`, `Dockerfile`):

```bash
docker compose up --build -d        # pages: localhost:7881, 7882, 7883; Grafana: localhost:3000
./scripts/compose_demo.sh           # 30 jobs through raed1; kills raed2 meanwhile; all end done
docker compose down -v              # stop and delete everything
```

The job API needs the token `$RAE_TOKEN` (default `demo`; set your own before `up`). Every port
is published on 127.0.0.1 only, and PostgreSQL, which trusts every connection, not at all.

## Run the service

```bash
cargo run --release --bin raed          # web page and API on http://127.0.0.1:7878, data in ./raed-data
curl --json '{"name":"hello","program":"echo","args":["hi"]}' localhost:7878/jobs
curl --json '{"name":"capped","program":"sh","args":["-c","sleep 5"],"limits":{"timeout_ms":1000}}' localhost:7878/jobs
curl localhost:7878/jobs                # every job with its state and attempts
curl 'localhost:7878/jobs?state=failed&order=newest&limit=50'   # filter and page (next page: &after=<last id>)
curl localhost:7878/jobs/counts         # jobs per state
curl localhost:7878/jobs/1
curl localhost:7878/jobs/1/output       # what its last attempt printed (stdout, stderr) and used
curl -X DELETE localhost:7878/jobs/2   # cancel: 200 if it was queued, 202 if running (killed
                                        #  within ~0.1 s), 409 if already finished
curl --json '{}' localhost:7878/jobs/2/retry   # run a failed or cancelled job again, as a new
                                               #  job (201, its id); the old one keeps its error
                                               #  (an Idempotency-Key works here too)
curl localhost:7878/metrics             # Prometheus metrics
```

The web page at http://127.0.0.1:7878 does the same with buttons: submit (with example jobs),
watch states live, filter, cancel, retry. It is one file, `src/ui.html`, compiled into `raed`; no
build step, no JavaScript libraries, and it only uses the JSON API above.

`POST /jobs` only accepts `Content-Type: application/json` (curl's `--json` sets it). Browsers let
any web site send text or form POSTs to `127.0.0.1` without asking; a JSON POST from another site
needs `raed`'s permission first (a CORS preflight), which it never gives.

**Retries back off.** A failed job waits before its next try: 1 s, then 2 s, 4 s… (at most 5 min,
`--retry-backoff-ms` changes the start), each with jitter so jobs that failed together don't all
come back at once.

**Priorities.** `"priority": "high"` (or `"low"`) moves a job ahead of normal jobs submitted up to
30 s before it (60 s for low ones). Waiting long enough beats any priority, so nothing starves.

**Resource-aware admission.** `raed --aware --workers 32` starts a job only if the CPU and memory
its name used before fit in what is free, instead of running `--workers` jobs whatever they need
(`--workers` becomes a ceiling). Needs are learned per job name from finished runs: CPU as the
95th percentile of cores used (too low only slows jobs), memory as the largest peak seen (too low
gets a job killed). Of a name never seen before, one job at a time runs (charged nothing) until one is measured; a job that waited 10 s
holds back smaller ones until it fits. The budget is the tightest limit of the cgroup `raed` runs
in and its parents (or the whole machine), 90 % of the memory; `--cores` and `--memory-mb`
override it. It also watches the cgroup's real memory use and memory pressure, and starts nothing
while memory stalls (`--no-brake` turns that off).

Measured with `./scripts/machine.sh` (a cgroup with 4 cores, 3 GiB, no swap; 66 mixed jobs: 2-core
encodes, 1.2 GiB jobs, 1-core jobs, sleeps; 3 interleaved runs each):

| | Wall time | CPU busy | OOM kills | Jobs lost |
|---|---|---|---|---|
| `--workers 4` | 29.8–30.4 s | 65–66 % | 0 (2 in one run of another workload) | 0 |
| `--workers 8` | 20.1–23.6 s | 79–87 % | 8–14 | 2–4 |
| `--workers 8` under systemd's default OOM policy | – | – | – | `raed` itself killed, 3 of 3 |
| `--aware --workers 32` | 22.9–24.6 s | 82–88 % | 0 | 0 |

About 20 % faster than the safe setting and as safe; 1–3 s slower than the unsafe one, which loses
jobs. With jobs whose memory history predicts badly (`WORKLOAD=surprise`: one name holding a
random 100–1,100 MiB), aware admission had 0–1 OOM kills per run and lost nothing (the killed job
was retried); the memory brake made no difference there.

**Schedules.** Recurring jobs, without cron on some other machine:

```bash
curl --json '{"every_secs":86400,"start_ms":1798768800000,"job":{"name":"backup","program":"backup.sh"}}' localhost:7878/schedules
curl localhost:7878/schedules                 # each with its last run
curl -X DELETE localhost:7878/schedules/1    # jobs it already queued stay
```
Runs are due at `start_ms + k × every_secs` (UTC milliseconds; default start: now). Every `raed`
looks about once a second and queues a due run with the idempotency key `schedule:{id}:{due}`,
so several `raed`s sharing a PostgreSQL queue queue each run once, with no leader. After an
outage only the latest missed run is queued, not one per miss. The page's "Repeat every" field
makes one.

**Concurrency groups.** Some resources can't be shared by many jobs at once: one GPU, an API with
a rate limit, a database that dislikes parallel dumps. Start `raed --group gpu=1 --group backup=2`
and submit jobs with `"group": "gpu"`: at most one of them runs at a time, whatever the free
workers, while other jobs go ahead of them. Only groups given to `raed` are accepted (400
otherwise). On PostgreSQL it holds across every `raed` sharing the queue (they must use the same
limits): measured with 6 runners racing for a group of 2, never more than 2; with the lock that
makes it exact removed, 10 to 12 ran at once.

**Limits for everyone.** A job that sets no timeout gets 1 hour (`--default-timeout-secs`), none
may ask for more than 24 hours (`--max-timeout-secs`), and with `--max-memory-mb M` none may ask
for more than M MiB and jobs that ask for nothing get M. Asking for too much is a 400, so one job
can't hold a worker forever.

**When full.** While 100,000 jobs are waiting (`--max-queued N`, 0: no limit), `POST /jobs`
answers 503 with `Retry-After: 5` instead of letting every job's wait grow without end. It is a
soft limit: submissions arriving at the same moment can overshoot it slightly.

**Database outages.** If the database stops answering (PostgreSQL restarting, the network
cut), `raed` keeps running: `/health` says 503, the runner waits (100 ms, doubling up to 5 s) and
keeps finished results until it can save them, and the PostgreSQL connection is replaced on the
next try. `/metrics` also shows jobs per state from the queue (`raed_jobs{state=...}`) and the
API's own requests by route and status with their latency (`raed_http_requests_total`,
`raed_http_request_seconds`).

**Slow clients.** 8 threads answer requests; a request must arrive whole within 5 s (408
otherwise), and when all threads are busy and 32 connections already wait, new ones get 503 at
once. One stalled or trickling client can't stop the others.

**Cleanup.** Finished jobs are deleted 7 days after they finish (`--retention-days N`, 0 keeps them),
except a job something still waiting depends on. A deleted job's idempotency key is free again.

**In order.** `"after": [3, 4]` starts a job only once jobs 3 and 4 are `done`. If one of them fails
or is cancelled, the job fails too ("job 3 it depends on did not succeed"), and so does anything
waiting for it. A job can only wait for jobs that already exist, so there can be no cycles.

**Later.** `"delay_ms": 60000` in the job starts it no earlier than a minute from now (at most 30
days). On PostgreSQL the time comes from the database's clock, so several machines agree on it.

**Retrying safely.** Send an `Idempotency-Key` header and a retried submission creates nothing new:
201 the first time, then 200 with the same job id. The database enforces it (a UNIQUE column), so
it holds even when several `raed`s receive the same key at once.

```bash
curl -H "Idempotency-Key: invoice-17" --json '{"name":"bill","program":"true"}' localhost:7878/jobs
```

**Access.** Without a token, `raed` only listens on `127.0.0.1` and only answers requests addressed
to `localhost`/`127.0.0.1`/`[::1]` (403 otherwise, which blocks DNS rebinding). To listen anywhere
else it needs a token, and then every `/jobs` request must carry it (401 otherwise); the web page
asks for it once and remembers it in that browser:

```bash
RAE_TOKEN=$(openssl rand -hex 16) cargo run --release --bin raed -- --listen 0.0.0.0:7878
curl -H "Authorization: Bearer $RAE_TOKEN" localhost:7878/jobs
```
`--token TOKEN` works too, but every user on the machine can see a command line in `ps`.

Ctrl+C (or SIGTERM) stops it gracefully: running jobs finish, queued jobs stay for the next start.
A job that holds up the shutdown can still be cancelled with `DELETE`.

Several instances can share one queue through PostgreSQL; if one dies, the others take over its
jobs once its leases expire, and a job submitted through one wakes the idle others at once
(`LISTEN`/`NOTIFY`):

```bash
./scripts/postgres.sh up
URL=postgresql://postgres@127.0.0.1:55432/postgres
cargo run --release --bin raed -- --listen 127.0.0.1:7878 --postgres $URL --lease-secs 5
cargo run --release --bin raed -- --listen 127.0.0.1:7879 --postgres $URL --lease-secs 5
```
Limits in `POST /jobs`: `memory_bytes`, `cpu_seconds`, `timeout_ms`, `cgroup_memory_bytes`,
`cgroup_cpu_percent`, `cgroup_max_pids` (cgroup limits need `./scripts/delegated.sh`).

## Run everything else

```bash
cargo test                              # all tests (cgroup and PostgreSQL tests skip themselves
                                        #  when their environment isn't there)
./scripts/delegated.sh cargo test --test cgroups   # cgroup tests for real

cargo run --release                     # main demo
cargo run --release --example admission # backpressure, admission control, memory budget
cargo run --release --example scheduling
cargo run --release --example arena
cargo run --release --example memory_return  # does freed memory go back to the OS? glibc vs. ours
cargo run --release --example serve     # live load; metrics at http://127.0.0.1:9898/metrics
./scripts/monitoring.sh up              # then open http://localhost:3000 (dashboard "Runtime")

cargo build --release                   # builds `hog`, needed by the next two
cargo run --release --example processes
cargo run --release --example history   # saves every job to runtime.db (SQLite) and queries it
cargo run --release --example durable   # kills a runner mid-work; a new one recovers the queue
./scripts/postgres.sh up                # PostgreSQL on 127.0.0.1:55432 (also enables its tests)
cargo run --release --example history -- postgres
cargo build --release --examples && ./scripts/delegated.sh ./target/release/examples/cgroups

cargo bench --bench scaling             # workers vs. CPU-bound and I/O-bound jobs
cargo bench --bench allocators          # glibc vs. arena vs. size classes
cargo bench --bench threads             # locked vs. thread-cached allocation
cargo bench --bench queues              # Mutex<VecDeque> vs. lock-free RingQueue
cargo bench --bench false_sharing       # packed vs. cache-line-padded counters
cargo bench --bench scheduler           # O(n) scan vs. O(log n) tree per scheduling decision
cargo bench --bench steal               # central queue vs. work stealing on fork-join work
cargo bench --bench pg_pool             # shared connection vs. connect per query vs. pools (needs PostgreSQL)
cargo bench --bench claim               # the durable queue alone: claims per second, with and without groups
cargo bench --bench global_alloc        # glibc under every allocation...
cargo bench --bench global_alloc --features thread-cache-alloc   # ...vs. this crate's allocator

cargo test --features thread-cache-alloc   # the whole suite on this crate's allocator

./scripts/machine.sh 32 --aware         # 66 mixed jobs on a 4-core, 3 GiB cgroup; also: 4, 8
./scripts/machine_parallel.sh 8         # the same jobs with GNU parallel -j 8
./scripts/load.sh sqlite 8 250          # 8 clients x 250 submits (or postgres)
./scripts/load.sh postgres 8 250 run    # the same jobs run end to end
PERF=1 ./scripts/load.sh sqlite         # with a CPU profile of raed (perf from linux-tools)

# every interleaving of small scenarios on the lock-free queue (loom)
RUSTFLAGS="--cfg rae_loom" CARGO_TARGET_DIR=target/loom cargo test --release --test loom_ring
```

---

Built with the help of Claude.
