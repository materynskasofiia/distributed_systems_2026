#!/usr/bin/env bash
# End-to-end test of iteration 3 (retries, catch-up) against real containers.
#
# 1. Self-check from the task: start M + S1 only; send Msg1 w=1, Msg2 w=2,
#    Msg3 w=3 (waits), Msg4 w=1 (doesn't wait); start S2 -> Msg3 returns and
#    S2 lists all 4.
# 2. docker pause S1 (memory kept, node silent): w=3 blocks, w=1 doesn't;
#    unpause -> everything delivered.
# 3. docker restart S2 (memory lost): the next write reveals the new boot id and
#    the master resends the whole log.
#
# Usage:  ./scripts/e2e_iteration3.sh
set -euo pipefail
cd "$(dirname "$0")/.."

export S1_DELAY=0 S2_DELAY=0 REPLICATION_TIMEOUT=2 RETRY_INITIAL_DELAY=0.5 RETRY_MAX_DELAY=3
MASTER=http://localhost:8000 SECONDARY1=http://localhost:8001 SECONDARY2=http://localhost:8002

fail() { echo "FAIL: $*" >&2; exit 1; }
post() {  # post <message> <w> -> prints the request time in seconds
  curl -sf -o /dev/null -w '%{time_total}' -X POST "$MASTER/messages" \
    -H 'Content-Type: application/json' -d "{\"message\": \"$1\", \"w\": $2}"
}
fast() { awk -v t="$1" 'BEGIN { exit !(t < 1) }'; }
list() { curl -sf --max-time 2 "$1/messages"; }
expected() {  # expected Msg1 Msg2 ... -> the JSON list the nodes should return
  local out="" i=1
  for text in "$@"; do out+="{\"id\":$i,\"message\":\"$text\"},"; i=$((i + 1)); done
  echo "[${out%,}]"
}
wait_up() {
  for _ in $(seq 1 30); do list "$1" >/dev/null 2>&1 && return; sleep 1; done
  fail "$1 is not responding"
}
eventually() {  # eventually <url> <expected json> <timeout seconds>
  for _ in $(seq 1 "$3"); do [[ "$(list "$1" || true)" == "$2" ]] && return; sleep 1; done
  fail "$1 returned $(list "$1" || true), expected $2"
}

docker compose build -q
docker compose up -d master secondary1   # S2 deliberately not started
trap 'docker compose logs --no-color > e2e_iteration3.log; docker compose down' EXIT
wait_up "$MASTER"; wait_up "$SECONDARY1"

echo "== 1. Self-check: M + S1 running, S2 not started"
t=$(post Msg1 1); echo "Msg1 w=1 -> ${t}s"; fast "$t" || fail "Msg1 (w=1) was blocked"
t=$(post Msg2 2); echo "Msg2 w=2 -> ${t}s"; fast "$t" || fail "Msg2 (w=2) was blocked"
post Msg3 3 > /dev/null &   # waits for S2
msg3_pid=$!
sleep 0.3
t=$(post Msg4 1); echo "Msg4 w=1 -> ${t}s (while Msg3 waits)"; fast "$t" || fail "Msg4 was blocked"
ALL4=$(expected Msg1 Msg2 Msg3 Msg4)
[[ "$(list "$MASTER")" == "$ALL4" ]] || fail "master is missing messages"
sleep 3
kill -0 "$msg3_pid" 2>/dev/null || fail "Msg3 (w=3) returned while S2 was down"
echo "Msg3 still waiting after 3s, as expected. Starting S2..."
docker compose up -d secondary2
wait_up "$SECONDARY2"
wait "$msg3_pid" || fail "Msg3 failed"
echo "Msg3 returned"
eventually "$SECONDARY2" "$ALL4" 15
echo "S2 -> $(list "$SECONDARY2")"

echo "== 2. docker pause S1 (state kept, node silent)"
docker compose pause secondary1
post Msg5 3 > /dev/null &
msg5_pid=$!
sleep 0.3
t=$(post Msg6 1); echo "Msg6 w=1 -> ${t}s (while S1 is paused)"; fast "$t" || fail "Msg6 was blocked"
sleep 3
kill -0 "$msg5_pid" 2>/dev/null || fail "Msg5 (w=3) returned while S1 was paused"
echo "Msg5 still waiting after 3s, as expected. Unpausing S1..."
docker compose unpause secondary1
wait "$msg5_pid" || fail "Msg5 failed"
echo "Msg5 returned"
ALL6=$(expected Msg1 Msg2 Msg3 Msg4 Msg5 Msg6)
eventually "$SECONDARY1" "$ALL6" 15
eventually "$SECONDARY2" "$ALL6" 15
echo "S1 -> $(list "$SECONDARY1")"

echo "== 3. docker restart S2 (in-memory log lost)"
docker compose restart secondary2
wait_up "$SECONDARY2"
echo "S2 after restart -> $(list "$SECONDARY2")"
[[ "$(list "$SECONDARY2")" == "[]" ]] || fail "a restarted S2 should be empty"
t=$(post Msg7 3); echo "Msg7 w=3 -> ${t}s"
ALL7=$(expected Msg1 Msg2 Msg3 Msg4 Msg5 Msg6 Msg7)
eventually "$SECONDARY2" "$ALL7" 15
echo "S2 -> $(list "$SECONDARY2")   (caught up)"

echo "PASS"
