#!/usr/bin/env bash
# End-to-end test of iteration 3 (retries, catch-up) against real containers.
#
# 1. Self-check from the task: start M + S1 only; send Msg1 w=1, Msg2 w=2,
#    Msg3 w=3 (waits), Msg4 w=1 (doesn't wait); start S2 -> Msg3 returns and
#    S2 lists all 4.
# 2. docker pause S1 (memory kept, node silent): w=3 blocks, w=1 doesn't; heartbeats
#    mark S1 unhealthy and its retries are parked; unpause -> everything delivered.
# 3. docker restart S2 (memory lost): without any new write, the heartbeat reveals the
#    new boot id and the master resends the whole log.
# 4. docker pause S1 and S2: the master has no quorum (1 of 3 nodes), goes read-only
#    and answers 503 even to w=1; reads still work; unpause -> writes accepted again.
#
# Usage:  ./scripts/e2e_iteration3.sh
set -euo pipefail
cd "$(dirname "$0")/.."

export S1_DELAY=0 S2_DELAY=0 REPLICATION_TIMEOUT=2 REPLICATION_TIMEOUT_MAX=8
export RETRY_INITIAL_DELAY=0.5 RETRY_MAX_DELAY=3
export HEARTBEAT_INTERVAL=1 HEARTBEAT_TIMEOUT=1 UNHEALTHY_AFTER=3
MASTER=http://localhost:8000 SECONDARY1=http://localhost:8001 SECONDARY2=http://localhost:8002

fail() { echo "FAIL: $*" >&2; exit 1; }
post() {  # post <message> <w> -> prints the request time in seconds
  curl -sf -o /dev/null -w '%{time_total}' -X POST "$MASTER/messages" \
    -H 'Content-Type: application/json' -d "{\"message\": \"$1\", \"w\": $2}"
}
fast() { awk -v t="$1" 'BEGIN { exit !(t < 1) }'; }
list() { curl -sf --max-time 2 "$1/messages"; }
status() {  # status <secondary name> -> healthy | suspected | unhealthy (from master /health)
  curl -sf --max-time 2 "$MASTER/health" |
    python3 -c "import json,sys; print(json.load(sys.stdin)['secondaries']['http://$1:8000']['status'])"
}
attempts() {  # attempts <secondary name> -> how many sends to it the master has logged
  docker compose logs master 2>/dev/null | grep -c -- "-> http://$1:8000: sending" || true
}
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
echo "Msg5 still waiting after 3s, as expected."
for _ in $(seq 1 10); do [[ "$(status secondary1)" == unhealthy ]] && break; sleep 1; done
[[ "$(status secondary1)" == unhealthy ]] || fail "S1 should be unhealthy, master says $(status secondary1)"
echo "GET /health -> $(curl -sf "$MASTER/health")"
sleep 2   # let the attempt in progress time out and park
before=$(attempts secondary1); sleep 6; after=$(attempts secondary1)
[[ "$before" == "$after" ]] || fail "retries to unhealthy S1 should be parked ($before -> $after sends in 6s)"
echo "No sends to S1 in 6s while it is unhealthy (retries parked). Unpausing S1..."
docker compose unpause secondary1
wait "$msg5_pid" || fail "Msg5 failed"
echo "Msg5 returned"
ALL6=$(expected Msg1 Msg2 Msg3 Msg4 Msg5 Msg6)
eventually "$SECONDARY1" "$ALL6" 15
eventually "$SECONDARY2" "$ALL6" 15
echo "S1 -> $(list "$SECONDARY1")"

[[ "$(status secondary1)" == healthy ]] || fail "S1 should be healthy again"

echo "== 3. docker restart S2 (in-memory log lost), no new writes"
docker compose restart secondary2
eventually "$SECONDARY2" "$ALL6" 15   # heartbeat sees the new boot id -> resend
echo "S2 -> $(list "$SECONDARY2")   (caught up through heartbeats, no write needed)"
[[ "$(docker compose logs master)" == *"secondary2:8000 restarted"* ]] || fail "master didn't log the restart"
t=$(post Msg7 3); echo "Msg7 w=3 -> ${t}s"
ALL7=$(expected Msg1 Msg2 Msg3 Msg4 Msg5 Msg6 Msg7)
eventually "$SECONDARY2" "$ALL7" 15

echo "== 4. docker pause S1 and S2 (no quorum -> read-only)"
mode() { curl -sf --max-time 2 "$MASTER/health" | python3 -c "import json,sys; print(json.load(sys.stdin)['mode'])"; }
docker compose pause secondary1 secondary2
for _ in $(seq 1 10); do [[ "$(mode)" == read-only ]] && break; sleep 1; done
[[ "$(mode)" == read-only ]] || fail "master should be read-only, it is $(mode)"
response=$(curl -s -w '\n%{http_code}' -X POST "$MASTER/messages" \
  -H 'Content-Type: application/json' -d '{"message": "Msg8", "w": 1}')
code=${response##*$'\n'}
echo "Msg8 w=1 -> HTTP $code ${response%$'\n'*}"
[[ "$code" == 503 ]] || fail "expected 503 while read-only, got $code"
[[ "$(list "$MASTER")" == "$ALL7" ]] || fail "reads should still work and Msg8 must not be stored"
echo "GET /messages on the master still works: 7 messages"
docker compose unpause secondary1 secondary2
for _ in $(seq 1 10); do [[ "$(mode)" == read-write ]] && break; sleep 1; done
[[ "$(mode)" == read-write ]] || fail "master should be read-write again"
t=$(post Msg8 3); echo "Msg8 w=3 -> ${t}s (quorum back)"
ALL8=$(expected Msg1 Msg2 Msg3 Msg4 Msg5 Msg6 Msg7 Msg8)
eventually "$SECONDARY1" "$ALL8" 15
eventually "$SECONDARY2" "$ALL8" 15

echo "PASS"
