#!/bin/sh
# make test entry point (run from code/). Exit != 0 on any failure. BIN=bin/asan reuses it for sanitizer builds.
# Sections: (1) validation + fork_check + verifier self-test: run everywhere;
#           (2) independent-process cases : Linux only — on macOS separately-attached
#               process-shared condvars hang, so they are skipped there. `sleep` below is TEST SETUP only (give
#               processes time to reach a blocked state); the program under test never polls.
B=${BIN:-bin}; PFX=/soa_p2_t$$; FAIL=0; NAMES=""; R=$(mktemp -d)
ok()  { echo "PASS $1"; }
bad() { echo "FAIL $1"; FAIL=1; }
expect_fail() { desc=$1; shift; if "$@" >/dev/null 2>&1; then bad "$desc"; else ok "$desc"; fi; }
expect_ok()   { desc=$1; shift; if "$@" >/dev/null 2>&1; then ok "$desc"; else bad "$desc"; fi; }
cleanup() { kill $(jobs -p) 2>/dev/null; for n in $NAMES $PFX; do $B/finisher --name $n --unlink >/dev/null 2>&1; done; rm -rf "$R"; }
trap cleanup EXIT

field()  { awk -F, -v k="$2" '$1==k{print $2}' "$1"; }                  # field <summary.csv> <metric>
kv()     { echo "$1" | tr ' ' '\n' | awk -F= -v k="$2" '$1==k{print $2}'; } # kv "<status line>" <key>
status() { $B/finisher --name "$1" --status; }
alive()  { kill -0 "$1" 2>/dev/null; }
mk()     { N="${PFX}_$1"; D="$R/$1"; mkdir -p "$D"; NAMES="$NAMES $N"; $B/creator --name $N --capacity $2 >/dev/null; }
vfy()    { python3 scripts/verify.py "$2" $3 >"$R/vfy.out" 2>&1 && ok "$1: verify.py" || { bad "$1: verify.py"; head -5 "$R/vfy.out"; }; }
# Test setup: a consumer starting after the cut-off is correctly refused, so wait until all C registered.
waitcons() { i=0; while [ "$(kv "$(status $1)" consumers)" != "$2" ] && [ $i -lt 100 ]; do sleep 0.1; i=$((i+1)); done; }
waitrc() { wait $2 && ok "$1" || bad "$1"; }                              # waitrc <desc> <pid>

# ---------------------------------------------------------------- (1) everywhere
N=$PFX
expect_fail "creator: missing args"        $B/creator
expect_fail "creator: capacity 0"          $B/creator --name $N --capacity 0
expect_fail "creator: capacity 1025"       $B/creator --name $N --capacity 1025
expect_fail "creator: capacity not number" $B/creator --name $N --capacity abc
expect_fail "creator: capacity overflow"   $B/creator --name $N --capacity 99999999999999999999
expect_fail "creator: bad name"            $B/creator --name nosl --capacity 8
expect_fail "producer: missing instance"   $B/producer --name /soa_p2_nope --id 1
expect_fail "consumer: missing instance"   $B/consumer --name /soa_p2_nope --id 1
expect_fail "finisher: missing instance"   $B/finisher --name /soa_p2_nope
expect_fail "producer: missing id"         $B/producer --name $N
expect_fail "producer: id 0"               $B/producer --name $N --id 0
expect_fail "producer: mean-ms 1001"       $B/producer --name $N --id 1 --mean-ms 1001
expect_fail "producer: mean-ms nan"        $B/producer --name $N --id 1 --mean-ms nan
expect_fail "producer: messages 0"         $B/producer --name $N --id 1 --messages 0
expect_fail "consumer: seed not number"    $B/consumer --name $N --id 1 --seed x
$B/creator --name $N --capacity 8 >/dev/null && ok "creator: create" || bad "creator: create"
expect_fail "creator: duplicate rejected"  $B/creator --name $N --capacity 8
expect_ok   "status of a fresh instance"   $B/finisher --name $N --status
expect_ok   "close of an instance without workers" $B/finisher --name $N
expect_ok   "recreate same name after close"       $B/creator --name $N --capacity 2
expect_ok   "close the recreated instance"         $B/finisher --name $N

# Same-mapping (fork) logic check + CSV verifier, on real logs
for a in "8 1 1 1000" "8 4 4 1000" "1 4 4 250" "8 32 32 200"; do
    d="$R/fc_$(echo $a | tr ' ' _)"; mkdir -p $d
    $B/fork_check $a $d >/dev/null && ok "fork_check $a" || bad "fork_check $a"
    vfy "fork_check $a" $d "--summary $d/sum.csv"
done
# verifier self-test: it must REJECT tampered logs
d="$R/fc_8_4_4_1000"; t="$R/tamper"; mkdir -p $t; cp $d/*.csv $t/
grep -v ",extract," $t/c1.csv > $t/c1.new; mv $t/c1.new $t/c1.csv
python3 scripts/verify.py $t >/dev/null 2>&1 && bad "verifier detects lost messages" || ok "verifier detects lost messages"
cp $d/*.csv $t/; grep ",extract," $t/c2.csv | head -1 >> $t/c2.csv
python3 scripts/verify.py $t >/dev/null 2>&1 && bad "verifier detects duplicates" || ok "verifier detects duplicates"
cp $d/*.csv $t/; awk 'BEGIN{FS=OFS=","} !d && $3=="extract"{$3="corrupt"; d=1} 1' $t/c3.csv > $t/c3.new; mv $t/c3.new $t/c3.csv
python3 scripts/verify.py $t >/dev/null 2>&1 && bad "verifier detects corruption" || ok "verifier detects corruption"

if [ "$(uname -s)" != Linux ]; then
    echo "SKIP independent-process cases (not Linux; run 'make docker-test' or 'make test' on Linux)"
    exit $FAIL
fi

# ---------------------------------------------------------------- (2) independent processes (Linux)
# run_case <label> <capacity> <P> <C> <msgs> <producer mean> <consumer mean>
run_case() {
    l=$1; mk $l $2; P=$3; C=$4; M=$5; pm=$6; cm=$7; cp=""; pp=""
    i=1; while [ $i -le $C ]; do $B/consumer --name $N --id $i --mean-ms $cm --seed $i --log $D/c$i.csv 2>/dev/null & cp="$cp $!"; i=$((i+1)); done
    i=1; while [ $i -le $P ]; do $B/producer --name $N --id $i --mean-ms $pm --seed $((20+i)) --messages $M --log $D/p$i.csv 2>/dev/null & pp="$pp $!"; i=$((i+1)); done
    for p in $pp; do waitrc "$l: producer exit" $p; done
    waitcons $N $C
    $B/finisher --name $N --summary $D/sum.csv >/dev/null 2>&1 && ok "$l: finisher" || bad "$l: finisher"
    for p in $cp; do waitrc "$l: consumer exit" $p; done
    exp=$((P*M))
    [ "$(field $D/sum.csv accepted)" = $exp ] && [ "$(field $D/sum.csv extracted)" = $exp ] && [ "$(field $D/sum.csv pending)" = 0 ] \
      && ok "$l: accepted=extracted=$exp, pending=0" || bad "$l: summary counts"
    vfy $l $D "--summary $D/sum.csv"
}
run_case fifo   8 1 1 1000 0 0
run_case conc   8 4 4 1000 0 0
run_case cap1   1 4 4 250  0 0
run_case paused 8 4 4 100  1 1
run_case stress 8 32 32 200 0 0

# Every participant writes its OWN CSV by default (no --log): results/<role>_<instance>_<id>.csv
mk deflog 8
$B/consumer --name $N --id 1 >/dev/null 2>&1 & cp=$!
$B/consumer --name $N --id 2 >/dev/null 2>&1 & cp2=$!
$B/producer --name $N --id 1 --messages 20 >/dev/null 2>&1 & pp=$!
$B/producer --name $N --id 2 --messages 20 >/dev/null 2>&1 & pp2=$!
wait $pp; wait $pp2; waitcons $N 2
$B/finisher --name $N >/dev/null 2>&1; wait $cp; wait $cp2
nm=${N#/}; okc=1
for f in producer_${nm}_1 producer_${nm}_2 consumer_${nm}_1 consumer_${nm}_2; do [ -s results/$f.csv ] || okc=0; done
[ $okc = 1 ] && ok "default: one CSV per producer and per consumer" || bad "default: one CSV per producer and per consumer"
mkdir -p $R/deflog; cp results/*_${nm}_*.csv $R/deflog/ 2>/dev/null; rm -f results/*_${nm}_*.csv
vfy deflog $R/deflog
expect_fail "no CSV when attach fails" sh -c "$B/producer --name /soa_p2_nope --id 1; ls results/producer_soa_p2_nope_1.csv"

# Buffer lleno: producer blocks with no consumer, then resumes when a consumer appears
mk full 4
$B/producer --name $N --id 1 --messages 100 --log $D/p1.csv 2>/dev/null & pp=$!
sleep 1; s=$(status $N)
[ "$(kv "$s" count)" = 4 ] && alive $pp && ok "full: producer blocked at capacity" || bad "full: producer blocked at capacity ($s)"
$B/consumer --name $N --id 1 --log $D/c1.csv 2>/dev/null & cp=$!
waitrc "full: producer resumed and finished" $pp
$B/finisher --name $N --summary $D/sum.csv >/dev/null 2>&1 && ok "full: close" || bad "full: close"
waitrc "full: consumer exit" $cp
[ "$(field $D/sum.csv extracted)" = 100 ] && ok "full: 100 extracted" || bad "full: 100 extracted"
vfy full $D "--summary $D/sum.csv"

# Buffer vacio: consumers block with no producer, then advance
mk empty 4
$B/consumer --name $N --id 1 --log $D/c1.csv 2>/dev/null & c1=$!
$B/consumer --name $N --id 2 --log $D/c2.csv 2>/dev/null & c2=$!
sleep 1; s=$(status $N)
[ "$(kv "$s" consumers)" = 2 ] && alive $c1 && alive $c2 && ok "empty: consumers blocked" || bad "empty: consumers blocked ($s)"
$B/producer --name $N --id 1 --messages 50 --log $D/p1.csv 2>/dev/null && ok "empty: producer advanced" || bad "empty: producer"
$B/finisher --name $N --summary $D/sum.csv >/dev/null 2>&1 && ok "empty: close" || bad "empty: close"
waitrc "empty: consumer 1 exit" $c1; waitrc "empty: consumer 2 exit" $c2
vfy empty $D "--summary $D/sum.csv"

# Cierre durante actividad: pending messages + blocked producers
mk act 4
cp=""; i=1; while [ $i -le 2 ]; do $B/consumer --name $N --id $i --mean-ms 5 --seed $i --log $D/c$i.csv 2>/dev/null & cp="$cp $!"; i=$((i+1)); done
pp=""; i=1; while [ $i -le 4 ]; do $B/producer --name $N --id $i --seed $i --log $D/p$i.csv 2>/dev/null & pp="$pp $!"; i=$((i+1)); done
sleep 1
$B/finisher --name $N --summary $D/sum.csv >/dev/null 2>&1 && ok "active: close" || bad "active: close"
for p in $pp; do waitrc "active: producer exit" $p; done
for p in $cp; do waitrc "active: consumer exit" $p; done
[ "$(field $D/sum.csv pending)" = 0 ] && [ "$(field $D/sum.csv accepted)" -gt 0 ] && ok "active: drained, pending=0" || bad "active: drained"
vfy active $D "--summary $D/sum.csv"
python3 scripts/verify_lifecycle.py "$D/sum.csv" "$D" >/dev/null 2>&1 \
  && ok "active: lifecycle audit and closure cut-off" || bad "active: lifecycle audit and closure cut-off"

# Cierre en vacio: waiting consumers wake and exit; instance without workers
mk idle 8
cp=""; i=1; while [ $i -le 3 ]; do $B/consumer --name $N --id $i --log $D/c$i.csv 2>/dev/null & cp="$cp $!"; i=$((i+1)); done
sleep 1
$B/finisher --name $N --summary $D/sum.csv >/dev/null 2>&1 && ok "idle: close" || bad "idle: close"
for p in $cp; do waitrc "idle: consumer woke and exited" $p; done
mk none 8
expect_ok "no workers: close" $B/finisher --name $N
expect_fail "no workers: name is gone after close" $B/finisher --name $N --status

# Cierre sin consumidor: rejected, stays OPEN; then succeeds with a consumer
mk noc 2
$B/producer --name $N --id 1 --messages 50 --log $D/p1.csv 2>/dev/null & pp=$!
sleep 1
expect_fail "noc: close rejected without consumer" $B/finisher --name $N
s=$(status $N); [ "$(kv "$s" state)" = 0 ] && ok "noc: instance stays OPEN" || bad "noc: instance stays OPEN ($s)"
$B/consumer --name $N --id 1 --log $D/c1.csv 2>/dev/null & cp=$!
sleep 1
$B/finisher --name $N --summary $D/sum.csv >/dev/null 2>&1 && ok "noc: close after adding consumer" || bad "noc: close after adding consumer"
wait $pp; waitrc "noc: consumer exit" $cp
vfy noc $D "--summary $D/sum.csv"

# Ids duplicados: unique per role for the whole instance life
mk dup 8
$B/consumer --name $N --id 1 --log $D/c1.csv 2>/dev/null & cp=$!
sleep 1
expect_fail "dup: second live consumer with same id" $B/consumer --name $N --id 1
$B/producer --name $N --id 1 --messages 5 --log $D/p1.csv 2>/dev/null && ok "dup: producer 1 ran" || bad "dup: producer 1"
expect_fail "dup: id reuse after producer left" $B/producer --name $N --id 1 --messages 5
$B/finisher --name $N --summary $D/sum.csv >/dev/null 2>&1 && ok "dup: close" || bad "dup: close"
waitrc "dup: consumer exit" $cp

# Aislamiento: two simultaneous instances
mk isoA 8; NA=$N; DA=$D
mk isoB 3; NB=$N; DB=$D
$B/consumer --name $NA --id 1 --log $DA/c1.csv 2>/dev/null & ca=$!
$B/consumer --name $NB --id 1 --log $DB/c1.csv 2>/dev/null & cb=$!
$B/producer --name $NA --id 1 --messages 300 --log $DA/p1.csv 2>/dev/null & pa=$!
$B/producer --name $NB --id 1 --messages 500 --log $DB/p1.csv 2>/dev/null & pb=$!
waitrc "iso: producer A" $pa; waitrc "iso: producer B" $pb
$B/finisher --name $NA --summary $DA/sum.csv >/dev/null 2>&1 && ok "iso: close A" || bad "iso: close A"
$B/finisher --name $NB --summary $DB/sum.csv >/dev/null 2>&1 && ok "iso: close B" || bad "iso: close B"
waitrc "iso: consumer A" $ca; waitrc "iso: consumer B" $cb
[ "$(field $DA/sum.csv extracted)" = 300 ] && [ "$(field $DB/sum.csv extracted)" = 500 ] && ok "iso: counts independent" || bad "iso: counts independent"
vfy isoA $DA "--summary $DA/sum.csv"; vfy isoB $DB "--summary $DB/sum.csv"

# Carreras de ciclo de vida: 2 finishers + late joiners during the close
mk race 4
cp=""; i=1; while [ $i -le 2 ]; do $B/consumer --name $N --id $i --mean-ms 1 --seed $i --log $D/c$i.csv 2>/dev/null & cp="$cp $!"; i=$((i+1)); done
pp=""; i=1; while [ $i -le 4 ]; do $B/producer --name $N --id $i --seed $i --log $D/p$i.csv 2>/dev/null & pp="$pp $!"; i=$((i+1)); done
sleep 1
$B/finisher --name $N --summary $D/sum.csv >/dev/null 2>&1 & f1=$!
$B/finisher --name $N --summary $D/sum2.csv >/dev/null 2>&1 & f2=$!
lj=""; i=20; while [ $i -le 39 ]; do
    $B/producer --name $N --id $i --messages 5 --log $D/p$i.csv >/dev/null 2>&1 & lj="$lj $!"
    $B/consumer --name $N --id $i --log $D/c$i.csv >/dev/null 2>&1 & lj="$lj $!"
    i=$((i+1)); done
wait $f1; r1=$?; wait $f2; r2=$?
[ $((r1 == 0)) -ne $((r2 == 0)) ] && ok "race: exactly one finisher closed" || bad "race: finishers rc=$r1,$r2"
for p in $pp $cp $lj; do wait $p; done   # late joiners may be rejected; the point is that nobody hangs
# Only the winning finisher generates a complete summary. The losing one
# may have created an empty CSV before soa_close() rejected its request.
if [ "$r1" -eq 0 ]; then
    summary_file="$D/sum.csv"
elif [ "$r2" -eq 0 ]; then
    summary_file="$D/sum2.csv"
else
    bad "race: no successful finisher"
    summary_file=""
fi
if [ -n "$summary_file" ]; then
    vfy race "$D" "--summary $summary_file"
    python3 scripts/verify_lifecycle.py "$summary_file" "$D" >/dev/null 2>&1 \
      && ok "race: lifecycle audit" || bad "race: lifecycle audit"
fi

[ $FAIL = 0 ] && echo "ALL TESTS PASSED" || echo "SOME TESTS FAILED"
exit $FAIL
