#!/usr/bin/env bash
# Runs one chaos row from the scenario matrix through scripts/chaos.sh, saves the
# evidence into results/<row>-<timestamp>/, and gives the row a verdict.
#
#   ./scripts/chaos_run.sh B                         # baseline: no fault; the run must complete cleanly (verdict NOT EXERCISED)
#   ./scripts/chaos_run.sh E1                        # kill the executor before the run starts
#   ./scripts/chaos_run.sh E4                        # kill the executor while a step is running
#   ./scripts/chaos_run.sh E6 [secs]                 # disconnect the executor mid-run (secs: 1-10)
#   ./scripts/chaos_run.sh D1 [device] [secs]        # disconnect a driver before the run starts (1-10)
#   ./scripts/chaos_run.sh D2 [device] [secs]        # disconnect a driver while its step runs (1-10)
#   ./scripts/chaos_run.sh S1 [secs]                 # storage down while the plate reader reads (1-10)
#   ./scripts/chaos_run.sh R [seed] [secs]           # random faults from chaos.sh, for secs (1-10)
#   ./scripts/chaos_run.sh all                       # every row above, for every device, one after another
#
# ACK_WAIT=10s ./scripts/chaos_run.sh ...           # the ack wait for this row (default 5m)
# EXPECT_STATUS=pending ./scripts/chaos_run.sh E6   # negative control: a wrong expectation must give FAIL
#
# Each row starts from a full teardown (docker compose down -v) and waits until
# every service is up and every instrument is idle. Chaos then runs for 1 to 10
# seconds after readiness.
#
# Verdicts: PASS, FAIL, or NOT EXERCISED (the fault did not overlap the run, or the
# step it targets never started). Exit codes: 0 PASS, 1 FAIL, 3 NOT EXERCISED.
#
# Every fault is applied by scripts/chaos.sh. This script only starts runs, waits
# for the moment a fault needs, and reads the results back.
set -uo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
cd "$HERE/.."

EXEC=${EXEC:-http://localhost:5002}
TIMEOUT=${TIMEOUT:-300}
READY_TIMEOUT=${READY_TIMEOUT:-180}
CHAOS=./scripts/chaos.sh
CURL=(curl -sf --max-time 10)
ROW=${1:-}
[ -n "$ROW" ] || { sed -n '2,23p' "$0" | sed 's/^# \{0,1\}//'; exit 2; }
shift

# all: every row this wrapper can drive, for every device, one after another.
# Slow by design: each row waits for its run to finish. Writes an index.
if [ "$ROW" = "all" ]; then
  ALL="results/ALL-$(date +%Y%m%d-%H%M%S)"
  mkdir -p "$ALL"
  {
    echo "| row | verdict | status | evidence |"
    echo "| --- | --- | --- | --- |"
  } > "$ALL/index.md"
  # The matrix is read from fd 3, and each row gets stdin from /dev/null: a child
  # that reads stdin would otherwise consume the rows that follow it.
  while read -r spec <&3; do
    [ -n "$spec" ] || continue
    first=${spec%% *}
    "$HERE/chaos_run.sh" $spec </dev/null 2>&1 | tee -a "$ALL/run.log"
    dir=$(ls -td "results/$first-"* 2>/dev/null | head -1)
    v=$(sed -n 's/^verdict: *//p' "$dir/summary.txt" 2>/dev/null)
    st=$(sed -n 's/^status: *//p' "$dir/summary.txt" 2>/dev/null)
    echo "| $spec | ${v:-no verdict} | ${st:-no status} | $dir |" >> "$ALL/index.md"
  done 3<<'MATRIX'
B
E1
E4
E6
D1 liquid-handler-1
D1 incubator-1
D1 plate-reader-1
D2 liquid-handler-1
D2 incubator-1
D2 plate-reader-1
S1
R 7
R 11
MATRIX
  cat "$ALL/index.md"
  exit 0
fi

# The chaos window, in seconds after readiness, is 1 to 10 for every row.
window() {
  case "$1" in
    ''|*[!0-9]*) echo "the chaos window must be a whole number of seconds, got '$1'" >&2; exit 2 ;;
  esac
  if [ "$1" -lt 1 ] || [ "$1" -gt 10 ]; then
    echo "the chaos window must be 1 to 10 seconds, got $1" >&2; exit 2
  fi
}

case "$ROW" in
  B|E1|E4|E6|D1|D2|S1|R) ;;
  *) echo "unknown row '$ROW'. Instrument faults (D4-D7, D9) are not in chaos.sh and are not run here." >&2; exit 2 ;;
esac
case "$ROW" in
  E6|S1) window "${1:-10}" ;;
  D1|D2|R) window "${2:-10}" ;;
esac

# ACK_WAIT sets how long JetStream waits for an ack before redelivering. It
# reaches the containers through an override file, not the given compose file.
ACK_WAIT=${ACK_WAIT:-5m}
case "$ACK_WAIT" in
  [0-9]*[smh]|[0-9]*ms) ;;
  *) echo "ACK_WAIT must be a duration such as 10s or 5m, got '$ACK_WAIT'" >&2; exit 2 ;;
esac

# HANG_DURATION is the hang the drivers simulate, and the executor's retry wait.
# One value is passed to the executor and the drivers through the same override.
HANG_DURATION=${HANG_DURATION:-30s}
case "$HANG_DURATION" in
  [0-9]*[smh]|[0-9]*ms) ;;
  *) echo "HANG_DURATION must be a duration such as 30s, got '$HANG_DURATION'" >&2; exit 2 ;;
esac

STAMP=$(date +%Y%m%d-%H%M%S)
OUT="results/$ROW-$STAMP"
mkdir -p "$OUT"
LOG="$OUT/log.txt"
say() { printf '%s %s\n' "$(date +%H:%M:%S)" "$*" | tee -a "$LOG"; }

# The override is kept with the row's evidence, so it is never picked up by
# compose on its own, and every compose command in this row uses the same pair.
OVERRIDE="$OUT/compose.ack.yml"
cat > "$OVERRIDE" <<YAML
services:
  executor:
    environment:
      - ACK_WAIT=$ACK_WAIT
      - HANG_DURATION=$HANG_DURATION
  liquid-handler-1:
    environment:
      - ACK_WAIT=$ACK_WAIT
  incubator-1:
    environment:
      - ACK_WAIT=$ACK_WAIT
  plate-reader-1:
    environment:
      - ACK_WAIT=$ACK_WAIT
YAML
COMPOSE=(docker compose -f docker-compose.yml -f "$OVERRIDE")
say "ack wait for this row: $ACK_WAIT, hang duration: $HANG_DURATION (override: $OVERRIDE)"

# A row that cannot be judged at all (no run, no start) is a FAIL with no record.
die_row() {
  say "FAIL: $*"
  printf 'verdict: FAIL\nstatus: not started\nreasons:\n  - %s\n' "$*" > "$OUT/summary.txt"
  exit 1
}

# new_run sets RUN_ID. It runs in the current shell, so a failure ends the row.
new_run() {
  RUN_ID=$("${CURL[@]}" -X POST "$EXEC/runs" -H 'Content-Type: application/json' -d '{}' | jq -r '.id' 2>/dev/null)
  if [ -z "$RUN_ID" ] || [ "$RUN_ID" = null ]; then die_row "the executor did not create a run"; fi
}

# start_run <run_id>: a start call that fails ends the row. Nothing is masked.
start_run() {
  "${CURL[@]}" -X POST "$EXEC/runs/$1/start" >/dev/null || die_row "the start call failed for run $1"
}

run_json() { "${CURL[@]}" "$EXEC/runs/$1"; }

# steps_in <run_id> <status> [device]: how many steps are in that status.
steps_in() {
  local dev=${3:-}
  run_json "$1" | jq -r --arg s "$2" --arg d "$dev" \
    '[.steps[] | select(.status == $s) | select($d == "" or .device_id == $d)] | length' 2>/dev/null || echo 0
}

# wait_until <run_id> <status> [device]: wait until a step is in that status.
wait_until() {
  local i
  for i in $(seq 1 "$TIMEOUT"); do
    [ "$(steps_in "$1" "$2" "${3:-}")" -gt 0 ] && return 0
    sleep 1
  done
  say "timed out waiting for a $2 step${3:+ on $3}"
  return 1
}

# wait_done <run_id>: wait for the run to finish, then report its status.
wait_done() {
  local i st
  for i in $(seq 1 "$TIMEOUT"); do
    st=$(run_json "$1" | jq -r '.status' 2>/dev/null)
    case "$st" in completed|failed|cancelled) echo "$st"; return 0 ;; esac
    sleep 1
  done
  echo "timeout"
}

# inject <command...>: apply a fault through chaos.sh, and record when it ran.
inject() {
  local t0 t1 rc
  t0=$(date +%s)
  "$@"
  rc=$?
  t1=$(date +%s)
  echo "$t0 $t1 $*" >> "$OUT/faults.txt"
  return $rc
}

# collect <run_id> <since>: save what the record and the instruments say.
collect() {
  local id=$1 since=$2
  run_json "$id" > "$OUT/run.json" 2>/dev/null
  "${CURL[@]}" "$EXEC/runs/$id/timeline" > "$OUT/timeline.json" 2>/dev/null
  "${COMPOSE[@]}" exec -T postgres psql -U lab_admin -d executor_db -tA \
    -c "select coalesce(json_agg(s order by position), '[]'::json) from (select name, device_id, status, attempts, position from steps where run_id='$id') s" \
    > "$OUT/steps.json" 2>&1
  "${COMPOSE[@]}" exec -T postgres psql -U lab_admin -d executor_db \
    -c "select name, device_id, status, attempts, retry_at, error from steps where run_id='$id' order by position" \
    > "$OUT/steps.txt" 2>&1
  "${COMPOSE[@]}" exec -T postgres psql -U lab_admin -d executor_db \
    -c "select id, step_name, attempt, device_id, published_at from outbox where run_id='$id' order by id" \
    > "$OUT/outbox.txt" 2>&1
  for p in 7101 7102 7103; do "${CURL[@]}" "localhost:$p/status" || true; done | jq -s . > "$OUT/instruments.json" 2>/dev/null
  "${COMPOSE[@]}" logs --no-color --since "$since" executor > "$OUT/executor.log" 2>&1
  "${COMPOSE[@]}" logs --no-color --since "$since" liquid-handler-1 incubator-1 plate-reader-1 > "$OUT/drivers.log" 2>&1
}

# judge <run_id> <expected>: sets VERDICT and REASONS from the saved evidence.
judge() {
  local id=$1 expect=$2 f
  REASONS=""
  NOT_EXERCISED=""
  for f in run.json steps.json instruments.json; do
    jq -e . "$OUT/$f" >/dev/null 2>&1 || REASONS="${REASONS}  - could not read $f\n"
  done
  if [ -z "$REASONS" ]; then
    local found
    found=$(jq -rn --arg id "$id" --arg expect "$expect" \
      --argjson run "$(cat "$OUT/run.json")" \
      --argjson steps "$(cat "$OUT/steps.json")" \
      --argjson inst "$(cat "$OUT/instruments.json")" '
      def execs: [ $inst[] | select(. != null) | .executions[] | select(.run_id == $id) ];
      ( if $run.status != $expect then ["status is \($run.status), expected \($expect)"] else [] end )
      + ( if $expect == "completed" then
            ( [ $steps[] | select(.status != "completed") | .name ] as $n
              | if ($n|length) > 0 then ["not completed: \($n|join(", "))"] else [] end )
          + ( [ $steps[] | select(.attempts != 1) | .name ] as $n
              | if ($n|length) > 0 then ["more than one attempt: \($n|join(", "))"] else [] end )
          + ( [ execs | group_by(.step_name)[] | select(length != 1) | .[0].step_name ] as $n
              | if ($n|length) > 0 then ["executed other than once: \($n|join(", "))"] else [] end )
          + ( if (execs|length) != ($steps|length)
                then ["instrument executions \(execs|length), steps \($steps|length)"] else [] end )
          else [] end )
      + ( if $expect == "pending" and (execs|length) != 0
            then ["an instrument executed \(execs|length) job(s) for a run that should not start"] else [] end )
      | .[]' 2>/dev/null)
    [ -n "$found" ] && REASONS="$(printf '%s\n' "$found" | sed 's/^/  - /')"$'\n'
  fi

  # The fault must have overlapped the run, or the row says nothing about it.
  if [ ! -s "$OUT/faults.txt" ]; then
    NOT_EXERCISED="no fault was applied"
  elif [ "$expect" != pending ]; then
    local started finished overlap=0 t0 t1 rest
    started=$(jq -r '.started_at // empty | sub("\\.[0-9]+"; "") | fromdateiso8601' "$OUT/run.json" 2>/dev/null)
    finished=$(jq -r '.finished_at // empty | sub("\\.[0-9]+"; "") | fromdateiso8601' "$OUT/run.json" 2>/dev/null)
    [ -n "$finished" ] || finished=$(date +%s)
    if [ -n "$started" ]; then
      while read -r t0 t1 rest; do
        if [ "$t0" -le "$finished" ] && [ "$t1" -ge "$started" ]; then overlap=1; fi
      done < "$OUT/faults.txt"
    fi
    [ "$overlap" -eq 1 ] || NOT_EXERCISED="no fault overlapped the run"
  fi

  if [ -n "$REASONS" ]; then VERDICT=FAIL
  elif [ -n "$NOT_EXERCISED" ]; then VERDICT="NOT EXERCISED"
  else VERDICT=PASS
  fi
}

summary() {
  local id=$1 st=$2 expect=$3
  {
    echo "row:      $ROW"
    echo "run:      $id"
    echo "status:   $st"
    echo "expected: $expect"
    echo "verdict:  $VERDICT"
    if [ -n "$NOT_EXERCISED" ]; then echo "not exercised: $NOT_EXERCISED"; fi
    if [ -n "$REASONS" ]; then echo "reasons:"; printf '%b' "$REASONS"; fi
    echo "steps:"
    jq -r '.[] | "  \(.name)  \(.status)  attempts=\(.attempts)  \(.device_id)"' "$OUT/steps.json" 2>/dev/null
    echo "instrument executions for this run:"
    jq --arg r "$id" '[.[] | select(. != null)] | [.[].executions[] | select(.run_id == $r)] | length' "$OUT/instruments.json" 2>/dev/null
  } | tee "$OUT/summary.txt" | tee -a "$LOG"
}

# reset: a full teardown, so no state from the previous row (database, ledgers,
# queues, a device still busy) can change this one.
reset_stack() {
  say "teardown: compose down -v (with the ack override)"
  "${COMPOSE[@]}" down -v --remove-orphans 2>&1 | tee -a "$LOG"
  say "bring up: compose up -d --build (with the ack override)"
  "${COMPOSE[@]}" up -d --build 2>&1 | tee -a "$LOG"
  [ "${PIPESTATUS[0]}" -eq 0 ] || { say "the stack did not start"; return 1; }
  wait_ready
}

# wait_ready: every service has started, every instrument is idle, and no
# instrument has a failure or hang rate. The rates come from the environment that
# compose inherits, so an exported *_PCT would otherwise leak into every row.
wait_ready() {
  local i ok svc p
  for i in $(seq 1 "$READY_TIMEOUT"); do
    ok=1
    "${CURL[@]}" --max-time 3 "$EXEC/health" >/dev/null || ok=0
    "${COMPOSE[@]}" logs --no-color executor 2>/dev/null | grep -q "executor ready" || ok=0
    for svc in liquid-handler-1 incubator-1 plate-reader-1; do
      "${COMPOSE[@]}" logs --no-color "$svc" 2>/dev/null | grep -q "ready" || ok=0
    done
    for p in 7101 7102 7103; do
      "${CURL[@]}" --max-time 3 "localhost:$p/status" \
        | jq -e '.busy == false and .fail_pct == 0 and .hang_pct == 0' >/dev/null 2>&1 || ok=0
    done
    if [ "$ok" -eq 1 ]; then say "stack ready after ${i}s"; return 0; fi
    sleep 1
  done
  say "stack not ready after ${READY_TIMEOUT}s"
  return 1
}

say "row $ROW: starting"
reset_stack || die_row "the stack is not ready"
SINCE=$(date -u +%Y-%m-%dT%H:%M:%SZ)

# A precondition the row needs (a step running, a plate read in progress) that
# never happens means the fault was not applied where the row says it was.
PRECONDITION_MISSED=""
EXPECT=completed
RUN_ID=""

case "$ROW" in
  B)
    new_run; id=$RUN_ID
    start_run "$id"
    say "no fault: waiting for the run to finish"
    st=$(wait_done "$id")
    ;;
  E1)
    EXPECT=pending
    new_run; id=$RUN_ID
    say "created $id, killing the executor before the start"
    inject $CHAOS kill executor 2>&1 | tee -a "$LOG"
    sleep 3
    ;;
  E4)
    new_run; id=$RUN_ID
    start_run "$id"
    wait_until "$id" running || PRECONDITION_MISSED="no step was running before the kill"
    say "step running, killing the executor"
    inject $CHAOS kill executor 2>&1 | tee -a "$LOG"
    st=$(wait_done "$id")
    ;;
  E6)
    secs=${1:-10}
    new_run; id=$RUN_ID
    start_run "$id"
    wait_until "$id" running || PRECONDITION_MISSED="no step was running before the disconnect"
    say "step running, disconnecting the executor for ${secs}s"
    inject $CHAOS disconnect executor "$secs" 2>&1 | tee -a "$LOG"
    st=$(wait_done "$id")
    ;;
  D1)
    dev=${1:-plate-reader-1}; secs=${2:-10}
    new_run; id=$RUN_ID
    say "disconnecting $dev for ${secs}s before the start"
    inject $CHAOS disconnect "$dev" "$secs" > "$OUT/fault.txt" 2>&1 &
    sleep 2
    start_run "$id"
    wait $! || true
    st=$(wait_done "$id")
    ;;
  D2)
    dev=${1:-liquid-handler-1}; secs=${2:-10}
    new_run; id=$RUN_ID
    start_run "$id"
    wait_until "$id" running "$dev" || PRECONDITION_MISSED="no step was running on $dev before the disconnect"
    say "step running on $dev, disconnecting it for ${secs}s"
    inject $CHAOS disconnect "$dev" "$secs" 2>&1 | tee -a "$LOG"
    st=$(wait_done "$id")
    ;;
  S1)
    secs=${1:-10}
    new_run; id=$RUN_ID
    start_run "$id"
    wait_until "$id" running plate-reader-1 || PRECONDITION_MISSED="the plate reader never started"
    say "plate reader running, storage down for ${secs}s"
    inject $CHAOS storage-down "$secs" 2>&1 | tee -a "$LOG"
    st=$(wait_done "$id")
    ;;
  R)
    seed=${1:-7}; secs=${2:-10}
    new_run; id=$RUN_ID
    say "random faults, seed $seed, for ${secs}s, alongside the run"
    inject $CHAOS random --seed "$seed" --for "$secs" > "$OUT/fault.txt" 2>&1 &
    start_run "$id"
    st=$(wait_done "$id")
    wait $! || true
    ;;
esac

id=${RUN_ID:-}
st=${st:-unknown}
[ -n "$id" ] || die_row "no run id was recorded"
[ -n "${EXPECT_STATUS:-}" ] && EXPECT=$EXPECT_STATUS
collect "$id" "$SINCE"
judge "$id" "$EXPECT"
if [ -n "$PRECONDITION_MISSED" ] && [ "$VERDICT" != FAIL ]; then
  VERDICT="NOT EXERCISED"
  NOT_EXERCISED="$PRECONDITION_MISSED"
fi
summary "$id" "$st" "$EXPECT"
say "verdict: $VERDICT"
say "evidence in $OUT"
case "$VERDICT" in
  PASS) exit 0 ;;
  FAIL) exit 1 ;;
  *) exit 3 ;;
esac
