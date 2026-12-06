# Technical reference — shared producer/consumer buffer

## 1. Introduction
A system of **producers and consumers running as independent processes** (not threads) that exchange fixed-size messages through a **bounded circular buffer** placed in **POSIX shared memory**. It includes:

- inter-process synchronization with `PTHREAD_PROCESS_SHARED` mutex and condition variables (no polling);
- an **orderly shutdown** driven by a `finisher` process: no accepted message is lost and resources are released only when nobody is using them;
- per-process **CSV logs**, an automatic **verifier** (duplicates, losses, corruption, FIFO) and **metrics** (throughput, mean/p95 latency, waits, shutdown duration);
- an **experiment** (3 capacities × 3 scenarios × 5 repetitions) with plots.

Synchronization and shutdown protocol: [`DESIGN.md`](DESIGN.md).

## 2. Architecture

Four independent executables (C17 + POSIX) that communicate only through one shared-memory segment identified by a name (`/soa_p2_g1`):

```
 creator ──creates/initializes──▶ ┌────────────────────────────────┐ ◀──shm_unlink── finisher
                                  │ shm_open segment (1 per instance)│
 producer 1..N ──push───────────▶ │ header: state, counters,        │──pop──▶ consumer 1..M
 (own process, own CSV)           │ mutex + 4 condvars, metrics     │        (own process, own CSV)
                                  │ ring of `capacity` messages     │
                                  └────────────────────────────────┘
```

| Executable | Role |
|---|---|
| `creator` | Creates the segment (`O_EXCL`), initializes it and publishes `ready=1` **last**. |
| `producer` | Registers, generates messages with seeded exponential pauses, inserts them (blocks when full) and deregisters. |
| `consumer` | Registers, extracts messages (blocks when empty), simulates processing and exits once the buffer is closed and drained. |
| `finisher` | Runs the shutdown protocol, writes the metrics summary and calls `shm_unlink`. Only one finisher can close; options `--status` and `--unlink`. |

### Repository layout
```
code/include/soa.h      shared layout (soa_shared_t, soa_msg_t) and internal API
code/src/               util.c shm.c buffer.c metrics.c log.c + creator/producer/consumer/finisher.c
code/tests/             run_tests.sh (make test), fork_check.c (fork-based logic check that produces logs for the verifier)
code/scripts/           verify.py, verify_lifecycle.py, run_experiment.sh, analyze.py
code/run_all_tests.sh   full validation on Linux (build, tests, ASan/UBSan, experiment, plots, evidence)
code/environment_id.sh  dumps OS/kernel/CPU/GCC as environment evidence
code/results/           outputs (git-ignored; version the chosen ones with `git add -f`)
code/Makefile, code/Dockerfile
docs/                   DESIGN.md (protocol), TECHNICAL.md (this file)
```

### Modules (`code/src/`)
| Module | Responsibility |
|---|---|
| `util.c` | Argument parsing/validation, monotonic clock, xorshift64* RNG (pauses `-mean·ln(1-u)`), verifiable payload. |
| `shm.c` | `soa_create` / `soa_attach` / `soa_detach` / `soa_destroy`; initialization of `PROCESS_SHARED` mutex and condvars. |
| `buffer.c` | `register`/`deregister`, `push`, `pop`, interruptible `pause` and `close` (the synchronization logic). |
| `metrics.c` | Writes the summary CSV from the accumulators stored in the segment. |
| `log.c` | Per-participant CSV (every participant always gets its own). |

## 3. How it is implemented

**Shared memory.** One segment per instance (`shm_open` + `ftruncate` + `mmap`) with a `soa_shared_t` header and `capacity` fixed-size slots (`soa_msg_t`, 64 B). It holds only indexes and values, **never pointers**. `creator` writes `ready=1` (release) last; `attach` checks `magic` and `ready` (acquire). If creation fails, only what that operation created is undone.

**Message.** `producer_id`, `sequence` (per producer, from 1), `enqueue_seq` (global, from 1, assigned under the mutex), `enqueue_time_ns` (`CLOCK_MONOTONIC`) and a deterministic payload: byte *i* = `(producer_id*31 + sequence*17 + i*7) & 0xff`, which lets corruption be detected.

**Synchronization.** One `pthread_mutex_t` protects all shared state and four `pthread_cond_t` separate the wait conditions, always inside `while(predicate)`:

| Condvar | Who waits / predicate |
|---|---|
| `not_full` | producer: `count == capacity && state == OPEN` |
| `not_empty` | consumer: `count == 0 && state == OPEN` |
| `lifecycle` | finisher: `active_producers + active_consumers > 0` |
| `pause_cv` | producer pause (`timedwait` with absolute deadline), interruptible by shutdown |

Pauses, simulated processing and CSV writes happen **outside** the mutex. There is no `sleep`/`usleep` or spinning in the coordination.

**Lifecycle and shutdown.** States `OPEN → CLOSING → CLOSED`. `close` rejects a second finisher and requires at least one registered consumer (or nothing active nor pending); if it fails, the instance stays `OPEN`. Moving to `CLOSING` is the **cut-off point**: anything before it is accepted, anything after is rejected. A `broadcast` wakes everyone; producers leave without inserting more, consumers drain and leave, and the finisher waits on `lifecycle` until all have deregistered. Primitives are **not destroyed** with `pthread_*_destroy`: the finisher only calls `shm_unlink` when nobody is left, and the same name can be recreated. Ids are unique per role for the whole life of the instance.

**Invariants.** `0 ≤ count ≤ capacity`; `accepted = extracted + count` (and `pending = 0` at the end); `enqueue_seq` and `dequeue_seq` consecutive from 1 (FIFO); nothing is accepted after leaving `OPEN`. The deadlock-freedom argument and design decisions are in [`docs/DESIGN.md`](DESIGN.md).

**Logs and metrics.**
- Log CSV: `role,id,event,t_ns,producer_id,sequence,enqueue_seq,dequeue_seq,occupancy`. Events: `register, insert, extract, corrupt, done, deregister`. Every producer/consumer **always** writes its own CSV (`results/<role>_<instance>_<id>.csv`; `--log <path>` or `--log none`).
- Finisher summary (`metric,value`, plus `#` notes): `accepted, extracted, pending, close_duration_ns` (CLOSING → after `shm_unlink`+`munmap`), `throughput_msgs_per_s, latency_mean_ns, latency_p95_ns`, `producer_<id>_wait_space_ns, producer_<id>_lock_ns, consumer_<id>_wait_data_ns, consumer_<id>_lock_ns`, and the lifecycle audit `state_open_ns, state_closing_ns, state_closed_ns, resources_released_ns, accepted_at_closing, extracted_at_closing, pending_at_closing, producers_at_closing, consumers_at_closing`.
- Accumulators are updated under the mutex inside the segment; p95 latency is approximate (log-linear histogram, error ≤ 1.6 %). Definitions and caveats in `docs/DESIGN.md` (Metrics).

## 4. Build
Requires GCC + make on 64-bit Linux (reference platform). `make test` also needs `python3` and `perl` (anti-hang alarm). Flags: `-std=c17 -Wall -Wextra -Wpedantic -Werror -pthread`.

> **macOS:** it builds and runs `fork_check`, but independent processes hang (a `pshared` condvar limitation). Validate on Linux or with Docker.

```
cd code
make              # bin/{creator,producer,consumer,finisher}
make help         # list of targets and variables
make clean
```

## 5. Usage
From `code/`:
```
bin/creator  --name /soa_p2_g1 --capacity 8
bin/consumer --name /soa_p2_g1 --id 1 --mean-ms 10 --seed 11 --log results/c1.csv
bin/producer --name /soa_p2_g1 --id 1 --mean-ms 5 --seed 21 --messages 1000 --log results/p1.csv
bin/finisher --name /soa_p2_g1 --summary results/summary.csv
```
Name: `/` + 1..30 characters `[A-Za-z0-9_.-]`. Capacity 1..1024. Ids 1..63 per role. `--mean-ms` 0..1000 (0 = no pauses). Without `--messages` the producer keeps going until shutdown.

Finisher utilities: `--status` prints `state=0|1|2 count= accepted= extracted= producers= consumers=` without closing; `--unlink` removes the name of an orphaned instance (development only).

## 6. How to run the tests

| Command (from `code/`) | What it does |
|---|---|
| `make test` | Automatic suite (`tests/run_tests.sh`, exit ≠ 0 on any failure). Section 1 runs on any OS: argument validation, create/close/recreate cycle, `fork_check` (1P1C, 4P4C, cap 1, 32P32C) + `verify.py`, and a verifier self-test with tampered logs (it must reject them). Section 2 (**Linux only**): the 12 assignment cases with independent processes (FIFO, 4×4, cap 1, full, empty, close during activity/when idle/without consumer, duplicate ids, isolation, lifecycle races, 32×32 stress) plus the lifecycle audit. |
| `make asan` / `make test-asan` | Builds with ASan+UBSan into `bin/asan/` and runs the whole suite against those binaries. |
| `make docker-test` | Builds and runs `make test` in a Linux container (`gcc:13`); useful from macOS. |
| `bash run_all_tests.sh` | Full validation on Linux: environment, build, `make test`, ASan/UBSan, manual run, experiment and plots. Stores evidence (logs, `SHA256SUMS.txt`, `final_status.txt`) in `results/evidence_runs/<date>_<pid>/`. Needs bash, make, cc, python3, perl, sha256sum, timeout, tee. |

Manual verification of a run:
```
python3 scripts/verify.py <logs-dir> --summary <logs-dir>/sum.csv    # duplicates, losses, ghosts, corruption, FIFO, sequences, deregistrations
python3 scripts/verify_lifecycle.py <logs-dir>/sum.csv <logs-dir>    # OPEN<CLOSING<CLOSED<released order, cut-off, pending = 0
```
The `sleep` in `run_tests.sh` is test setup only (it gives processes time to reach a blocked state); the programs themselves never poll.

## 7. Experiment
```
make experiment          # or: make docker-experiment (Linux in a container)
make experiment-quick    # short run (1 repetition, 50 msgs/producer)
make experiment LOGS=off # repeat without logs to measure their cost
make analyze DIR=results/resultado-...   # regenerate tables and plots
```
Design: capacities {1, 8, 64} × scenarios {fast producer 2/8 ms, fast consumer 8/2 ms, balanced 5/5 ms}, 4P/4C, 200 msgs/producer, 5 repetitions, shutdown once the producers finish, every run checked with `verify.py`. Each execution creates `results/resultado-<UTC>-<random>/` with `raw/`, `env.txt` (CPU, OS, compiler, commit), `commands.txt` (commands and seeds), `runs.csv`, `stats.csv` (mean ± deviation), `summary.md` and `graphs/*.png`; `results/latest` points to the last one. Variables: `CAPS REPS MSGS P C BASE_SEED LOGS=on|off MODE`. On macOS only `MODE=fork` works (pipeline check, **not valid data**).

## 8. Documentation
- [`docs/DESIGN.md`](DESIGN.md): resources, primitives, operations, invariants, safe shutdown, deadlock freedom, decisions, metrics and lifecycle audit.
