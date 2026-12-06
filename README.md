# Shared-Memory Bounded Buffer

**Process-Shared Bounded Buffer with Orderly Shutdown: Design, Verification and Experimental Evaluation**

📄 [Read the paper (PDF)](shared-memory-bounded-buffer.pdf)

Independent producer and consumer **processes** (not threads) exchange fixed-size messages through a bounded circular buffer in **POSIX shared memory**. Synchronization uses one process-shared mutex and four process-shared condition variables placed inside the segment. A `finisher` process drives an orderly shutdown with a well-defined cut-off point, a single finisher and safe resource release.

## Highlights

- FIFO extraction with no loss or duplication, backed by explicit invariants and a deadlock-freedom argument.
- Four executables — `creator`, `producer`, `consumer`, `finisher` — communicating only through the shared segment.
- Per-process CSV logs, an automatic verifier (duplicates, losses, corruption, FIFO order) and lifecycle checks.
- Test suite covering 12 functional cases plus stress (32 producers × 32 consumers, 6,400 messages) and ASan/UBSan runs.
- Experiment over 9 configurations (capacity 1/8/64 × 3 rate ratios × 5 repetitions) measuring throughput, latency, waits and logging cost.

## Key results

- Raising capacity from 1 to 64 increased throughput by **14.5 %** under balanced rates, but by at most **1.2 %** when one side dominated.
- Under faster production, mean latency grew from **1.89 ms to 118.82 ms**.
- All 45 runs (36,000 messages) verified with no loss, duplication or FIFO violation.

## Build and run

Requirements: GCC (C17), `make`, Linux for the independent-process cases (macOS runs a `fork`-based variant), Python 3 + matplotlib for analysis. Docker is optional.

```bash
cd code
make                 # build creator, producer, consumer, finisher
make test            # automatic test suite
make asan            # suite under AddressSanitizer + UBSan
make docker-test     # run the suite in a Linux container
make experiment      # full 3×3×5 experiment and plots
bash run_all_tests.sh  # complete validation on Linux with stored evidence
```

Full CLI and protocol details: [`docs/TECHNICAL.md`](docs/TECHNICAL.md) and [`docs/DESIGN.md`](docs/DESIGN.md).

## Repository layout

```
code/        C sources, Makefile, Dockerfile, tests, verifier and experiment scripts
docs/        protocol design and technical reference
latex-code/  LaTeX source of the paper (IEEEtran) and figures
shared-memory-bounded-buffer.pdf   compiled paper
```

## Authors

- Samir Cabrera — Costa Rica Institute of Technology
- Andrés Chavarría — Costa Rica Institute of Technology
