# Design: synchronization and shutdown

## Resources
- One `shm_open(name, O_CREAT|O_EXCL)` segment per instance, `ftruncate`, `mmap`. Layout in `code/include/soa.h` (`soa_shared_t` + `capacity` fixed-size slots). Values and indexes only.
- Creation: `creator` initializes everything and writes `ready=1` (release) **last**; `attach` requires `magic` and `ready` (acquire). If anything fails, `creator` calls `shm_unlink` only on the name it created.
- Private per process: RNG, CSV file, local counters, mapping.

## Primitives
One `pthread_mutex_t` and four `pthread_cond_t`, all `PTHREAD_PROCESS_SHARED`, inside the segment.
| Object | Protects / predicate |
|---|---|
| `mutex` | all shared state (ring, counters, state, registry) |
| `not_full` | producer waits while `count == capacity && state == OPEN` |
| `not_empty` | consumer waits while `count == 0 && state == OPEN` |
| `lifecycle` | finisher waits while `active_producers + active_consumers > 0` |
| `pause_cv` | producer pause: waits until the deadline or `state != OPEN` (`timedwait`, no polling) |

Every wait is inside `while(predicate)`. Pauses, simulated processing and CSV writes happen outside the mutex (data is captured under the mutex and written afterwards). Only `pause_cv` is waited on with a deadline; there is no `sleep`/`usleep` in the coordination.

## Operations (effect = moment under the mutex at which the state changes)
- **register**: under the mutex, rejects if `state != OPEN` or the id was ever used in the instance; otherwise marks `used/registered` and `active++`.
- **push**: waits on `not_full` while full and OPEN; if `state != OPEN` → rejected (not counted as accepted). Otherwise: assigns `enqueue_seq`, `enqueue_time_ns`, copies into slot `tail`, `count++`, `accepted++`, captures occupancy, `signal(not_empty)`. *Effect = the `count++` under the mutex*.
- **pop**: waits on `not_empty` while empty and OPEN; if empty and not OPEN → done (nothing more can arrive). Otherwise: takes `head`, `count--`, `extracted++`, `dequeue_seq++`, `signal(not_full)`.
- **deregister**: `active--`, `broadcast(lifecycle)`.
- **close** (finisher), everything under the mutex except the wait:
  1. rejects if `closer_present` (another finisher);
  2. precondition: `active_consumers > 0` or (`active_producers == 0` and `count == 0`); otherwise error and **the instance stays OPEN**;
  3. `closer_present=1; state=CLOSING` (cut-off point) and `broadcast` on `not_full`, `not_empty`, `pause_cv`;
  4. `while (active_producers + active_consumers > 0) wait(lifecycle)`;
  5. `state=CLOSED`, takes `accepted/extracted/pending` and the lifecycle timestamps; then (outside the mutex) the finisher copies the statistics into a local snapshot, calls `shm_unlink` and `munmap`, and computes the duration.

## Invariants
- I1 `0 ≤ count ≤ capacity` (only modified under the mutex, after the predicate).
- I2 `accepted = extracted + count` at every point observable under the mutex; at the end `count = 0`.
- I3 `enqueue_seq` consecutive from 1 and `dequeue_seq` consecutive from 1; the ring is FIFO ⇒ the message with `enqueue_seq = k` leaves with `dequeue_seq = k`.
- I4 After `state != OPEN` no push or registration is accepted.

## Shutdown and safe destruction
- Producers leave when they see `state != OPEN` (blocked on `not_full`, paused on `pause_cv`, or at the next push). Consumers drain until `count == 0` and leave; those waiting on empty are woken by the `broadcast`.
- A shutdown from OPEN with registered consumers guarantees draining: consumers do not leave while `count > 0`.
- **Mutex/condvars are not destroyed with `pthread_*_destroy`**: the segment is freed when the last process unmaps it; the finisher only calls `shm_unlink` when `active == 0` and `state == CLOSED`. A process that did `attach` before the shutdown but has not registered yet finds `state != OPEN` under the same mutex and backs off; it never uses a "destroyed" primitive. Recreating the name creates a new segment.
- Assumption: cooperating participants; if a process dies holding the mutex there is no recovery (out of scope).

## Deadlock freedom (argument)
A producer only waits with `count == capacity` and OPEN; then there are messages and, if consumers are registered, one of them can progress (it waits for nothing a producer must do). A consumer only waits with `count == 0` and OPEN; producers do not wait for consumers in that case. Nobody waits while holding the mutex (cond_wait releases it). The finisher waits on `lifecycle` without holding the mutex, and every participant terminates after the cut-off.

## Decisions
- mutex+condvars instead of semaphores: the `OPEN/CLOSING` state and compound predicates (`full && open`) are expressed directly; with semaphores the shutdown would need extra "wake-up permits". (Compare in the report with Dijkstra §4.3.)
- A single mutex (coarse granularity): the critical section is copying a 64 B message; simple to reason about.
- `signal` (not `broadcast`) on the normal path: each push/pop enables at most one participant of the other kind.

## Metrics (step 6)
Everything is accumulated **under the mutex** in the segment (`soa_pstats_t pstats[role][id]`, histogram, counters) and the finisher reads it after `CLOSED`, when nobody modifies it (`metrics.c`).
- `lock_ns` (per process): time acquiring the mutex before push/pop (excludes `cond_wait`).
- `wait_ns` (per process): time inside the `cond_wait` loop waiting for space (producer) or data (consumer). It **includes** re-acquiring the mutex on wake-up, so it is not time exclusively due to that cause (declared in the CSV).
- Latency = extraction instant − `enqueue_time_ns`, measured under the mutex in `pop`. Exact mean (sum/count); **approximate p95** from a log-linear histogram (64 exact buckets and 64 per power of 2, error ≤ 1.6 %), to avoid storing one sample per message in shared memory.
- Throughput = extracted / (first operation attempt by any worker → last extraction), `CLOCK_MONOTONIC`.
- Shutdown (`close_duration_ns`) = `closing_start_ns` (on moving to CLOSING) → `resources_released_ns`, measured **after `shm_unlink` and `munmap`** in the finisher (not only up to `CLOSED`).
- Producer pauses and simulated consumer processing do not count as waiting.
Cost: two clock reads per operation under the mutex (to be discussed in the report together with the cost of the logs).

## Lifecycle audit
The summary includes `state_open_ns ≤ state_closing_ns ≤ state_closed_ns ≤ resources_released_ns` (CLOCK_MONOTONIC; CLOSING/CLOSED are captured under the mutex) and the cut-off snapshot: `accepted/extracted/pending_at_closing`, `producers/consumers_at_closing`. `code/scripts/verify_lifecycle.py <sum.csv> [logs-dir]` checks the timestamp order, `close_duration_ns = released − CLOSING`, that nothing was accepted after the cut-off (`accepted_at_closing = accepted`), `accepted = extracted + pending` and `pending = 0` at the end; with the logs directory it compares the `enqueue` events against the CLOSING cut-off. CSV registration timestamps are not used as linearization points (they are written after the protected operation). It runs in `run_tests.sh` (active shutdown and race cases).

## Log verification (step 5)
`code/scripts/verify.py <dir> [--summary sum.csv]` cross-checks `p*.csv` and `c*.csv` by identity `(producer_id, sequence)`: duplicates, losses, ghosts, `corrupt`, unique/consecutive/matching `enqueue_seq`, unique/consecutive `dequeue_seq`, FIFO by `dequeue_seq`, per-producer order, registration/deregistration and consistency with the summary. FIFO is proven with `dequeue_seq` (real extraction order), not with the order in which files were written.
