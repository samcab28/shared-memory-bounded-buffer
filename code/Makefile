# Proyecto 2 — SOA. Run `make help` for the target list.
CC      ?= gcc
CFLAGS  := -std=c17 -Wall -Wextra -Wpedantic -Werror -pthread -O2 -g -Iinclude
LDFLAGS := -pthread
LDLIBS  := -lm
ifeq ($(shell uname -s),Linux)
LDLIBS  += -lrt
endif

BIN     := creator producer consumer finisher
COMMON  := src/util.c src/shm.c src/buffer.c src/log.c src/metrics.c
SAN     := -fsanitize=address,undefined -fno-omit-frame-pointer

.DEFAULT_GOAL := all

help: ## Show this help
	@echo "Targets (run from code/):"
	@awk -F':.*## ' '/^[a-zA-Z_-]+:.*## /{printf "  %-20s %s\n", $$1, $$2}' $(MAKEFILE_LIST)
	@echo ""
	@echo "Experiment knobs (env): CAPS=\"1 8 64\" REPS=5 MSGS=200 P=4 C=4 BASE_SEED=1000 LOGS=on|off MODE=procs|fork"
	@echo "  e.g. make experiment LOGS=off        # same experiment without CSV logs (measures the log cost)"
	@echo "Every experiment run writes a NEW folder results/resultado-<utc>-<random>/ (results/latest -> newest)."
	@echo "Participants always write their own CSV (default results/<role>_<instance>_<id>.csv; --log none disables)."

all: $(BIN:%=bin/%) ## Build creator, producer, consumer, finisher into bin/

bin/%: src/%.c $(COMMON) include/soa.h | bin
	$(CC) $(CFLAGS) $< $(COMMON) -o $@ $(LDFLAGS) $(LDLIBS)

bin:
	mkdir -p bin

asan: $(BIN:%=bin/asan/%) ## Build the 4 executables with ASan+UBSan into bin/asan/
bin/asan/%: src/%.c $(COMMON) include/soa.h
	mkdir -p bin/asan
	$(CC) $(CFLAGS) $(SAN) $< $(COMMON) -o $@ $(LDFLAGS) $(LDLIBS)

bin/fork_check: tests/fork_check.c $(COMMON) include/soa.h | bin
	$(CC) $(CFLAGS) $< $(COMMON) -o $@ $(LDFLAGS) $(LDLIBS)

bin/asan/fork_check: tests/fork_check.c $(COMMON) include/soa.h
	mkdir -p bin/asan
	$(CC) $(CFLAGS) $(SAN) $< $(COMMON) -o $@ $(LDFLAGS) $(LDLIBS)

# The alarm only detects lack of progress (hang); it is not part of the synchronisation.
test: all bin/fork_check ## Run the automated test suite (independent-process cases need Linux)
	perl -e 'alarm 300; exec @ARGV' sh tests/run_tests.sh

test-asan: asan bin/asan/fork_check ## Whole test suite against the ASan+UBSan binaries
	UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1 BIN=bin/asan perl -e 'alarm 600; exec @ARGV' sh tests/run_tests.sh

experiment: all bin/fork_check ## Full experiment: 3 capacities x 3 scenarios x 5 reps + graphs (Linux)
	sh scripts/run_experiment.sh

experiment-quick: all bin/fork_check ## Smoke run of the experiment (1 rep, 50 msgs/producer); use MODE=fork on macOS (dev only)
	REPS=1 MSGS=50 sh scripts/run_experiment.sh

analyze: ## Re-generate tables/graphs for a folder: make analyze DIR=results/resultado-...
	python3 scripts/analyze.py $(DIR)

docker-test: ## Build + run `make test` in a Linux container (gcc:13)
	docker build -t soa-p2 .
	docker run --rm soa-p2

docker-experiment: ## Run the full experiment in a Linux container, results copied to ./results
	docker build -t soa-p2 .
	docker run --rm -v "$(CURDIR)/results:/app/results" soa-p2 make experiment

clean: ## Remove binaries and default participant CSVs (results/resultado-* folders are kept)
	rm -rf bin results/*.csv

.PHONY: help all asan test test-asan experiment experiment-quick analyze docker-test docker-experiment clean
