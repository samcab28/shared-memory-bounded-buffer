#!/bin/sh
# Required experiment (specification): capacities {1,8,64} x 3 scenarios, 4P/4C, 200 msgs/producer, 5 repetitions,
# close requested when all producers finished. Every invocation writes to a NEW folder
#   results/resultado-<UTC timestamp>-<random>/   (raw CSVs, env.txt, commands.txt, runs.csv, stats.csv, graphs/)
# so earlier runs are never overwritten (traceability).
#
# Env knobs: CAPS="1 8 64" REPS=5 MSGS=200 P=4 C=4 BASE_SEED=1000 LOGS=on|off
#            MODE=procs (real independent processes; the official mode, needs Linux)
#            MODE=fork  (DEV ONLY: forked processes via tests/fork_check, to exercise this pipeline on macOS)
# Run from code/ (make experiment).
set -u
CAPS=${CAPS:-"1 8 64"}; REPS=${REPS:-5}; MSGS=${MSGS:-200}; P=${P:-4}; C=${C:-4}
BASE_SEED=${BASE_SEED:-1000}; LOGS=${LOGS:-on}; MODE=${MODE:-procs}; B=${BIN:-bin}
SCENARIOS="prod_fast:2:8 cons_fast:8:2 balanced:5:5"   # name:producer-mean-ms:consumer-mean-ms

if [ "$MODE" = procs ] && [ "$(uname -s)" != Linux ]; then
    echo "MODE=procs needs Linux (process-shared condvars between separately attached processes hang on macOS)." >&2
    echo "Use 'make docker-experiment' or a Linux host. MODE=fork exists for DEV ONLY pipeline checks." >&2
    exit 2
fi

OUT="results/resultado-$(date -u +%Y%m%d-%H%M%S)-$(od -An -N3 -tx1 /dev/urandom | tr -d ' \n')"
mkdir -p "$OUT/raw" "$OUT/graphs" || exit 1
{
    echo "date_utc=$(date -u +%FT%TZ)"; echo "mode=$MODE"; echo "logs=$LOGS"
    echo "caps=$CAPS reps=$REPS msgs_per_producer=$MSGS producers=$P consumers=$C base_seed=$BASE_SEED"
    echo "scenarios=$SCENARIOS"
    echo "uname=$(uname -a)"
    echo "cpu=$( (lscpu 2>/dev/null | grep -m1 'Model name' | sed 's/.*: *//') || true)$(sysctl -n machdep.cpu.brand_string 2>/dev/null)"
    echo "cores=$( (nproc 2>/dev/null) || sysctl -n hw.ncpu 2>/dev/null)"
    echo "compiler=$(${CC:-cc} --version 2>/dev/null | head -1)"
    echo "python=$(python3 --version 2>&1)"
    echo "git_commit=$(git rev-parse HEAD 2>/dev/null || echo n/a)"
    [ "$MODE" = fork ] && echo "WARNING=MODE=fork is a development check, NOT valid experiment data"
} > "$OUT/env.txt"
: > "$OUT/commands.txt"
echo "experiment output: $OUT"

FAILED=0
for cap in $CAPS; do
  for sc in $SCENARIOS; do
    name=${sc%%:*}; rest=${sc#*:}; pm=${rest%%:*}; cm=${rest#*:}
    rep=1
    while [ $rep -le "$REPS" ]; do
        d="$OUT/raw/cap${cap}_${name}_rep${rep}"; mkdir -p "$d"
        seed=$((BASE_SEED + rep * 100))             # producer i: seed+i ; consumer i: seed+50+i
        n="/soa_p2_exp_$$"
        echo "== cap=$cap scenario=$name rep=$rep (producer mean ${pm}ms, consumer mean ${cm}ms, seed base $seed)"
        if [ "$MODE" = fork ]; then
            echo "FC_PMEAN=$pm FC_CMEAN=$cm FC_SEED=$seed $B/fork_check $cap $P $C $MSGS $d" >> "$OUT/commands.txt"
            FC_PMEAN=$pm FC_CMEAN=$cm FC_SEED=$seed $B/fork_check $cap $P $C $MSGS "$d" >/dev/null 2>&1 || { echo "  RUN FAILED"; FAILED=1; }
        else
            if [ "$LOGS" = off ]; then lp() { echo none; }; else lp() { echo "$d/$1.csv"; }; fi
            echo "$B/creator --name $n --capacity $cap" >> "$OUT/commands.txt"
            $B/creator --name $n --capacity $cap >/dev/null || { echo "  creator failed"; FAILED=1; rep=$((rep+1)); continue; }
            cp=""; pp=""; i=1
            while [ $i -le "$C" ]; do
                echo "$B/consumer --name $n --id $i --mean-ms $cm --seed $((seed+50+i)) --log $(lp c$i)" >> "$OUT/commands.txt"
                $B/consumer --name $n --id $i --mean-ms $cm --seed $((seed+50+i)) --log "$(lp c$i)" 2>/dev/null & cp="$cp $!"; i=$((i+1))
            done
            i=1
            while [ $i -le "$P" ]; do
                echo "$B/producer --name $n --id $i --mean-ms $pm --seed $((seed+i)) --messages $MSGS --log $(lp p$i)" >> "$OUT/commands.txt"
                $B/producer --name $n --id $i --mean-ms $pm --seed $((seed+i)) --messages $MSGS --log "$(lp p$i)" 2>/dev/null & pp="$pp $!"; i=$((i+1))
            done
            for x in $pp; do wait $x || { echo "  producer failed"; FAILED=1; }; done
            # A consumer that starts after the cut-off is (correctly) refused: wait until all are registered.
            t=0; while [ "$($B/finisher --name $n --status | tr ' ' '\n' | awk -F= '$1=="consumers"{print $2}')" != "$C" ] && [ $t -lt 100 ]; do sleep 0.1; t=$((t+1)); done
            echo "$B/finisher --name $n --summary $d/sum.csv" >> "$OUT/commands.txt"
            $B/finisher --name $n --summary "$d/sum.csv" >/dev/null 2>&1 || { echo "  finisher failed"; FAILED=1; $B/finisher --name $n --unlink >/dev/null 2>&1; }
            for x in $cp; do wait $x || { echo "  consumer failed"; FAILED=1; }; done
        fi
        if [ "$LOGS" != off ]; then
            python3 scripts/verify.py "$d" --summary "$d/sum.csv" >"$d/verify.txt" 2>&1 || { echo "  VERIFY FAILED (see $d/verify.txt)"; FAILED=1; }
        fi
        rep=$((rep+1))
    done
  done
done

python3 scripts/analyze.py "$OUT" || FAILED=1
ln -sfn "$(basename "$OUT")" results/latest 2>/dev/null
echo "done -> $OUT  (graphs in $OUT/graphs, tables: runs.csv stats.csv summary.md)"
exit $FAILED
