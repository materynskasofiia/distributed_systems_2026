#!/usr/bin/env bash
# End-to-end acceptance test of iteration 2 (write concern) against real containers.
#
#   Start M + S1 + S2 (S2 delayed by S2_DELAY seconds)
#   send (Msg1, w=1) - Ok, immediately
#   send (Msg2, w=2) - Ok, immediately (S1 is fast)
#   send (Msg3, w=3) - waits for S2
#   send (Msg4, w=1) - Ok, immediately: not blocked by Msg3
#   S2 lags behind M and S1 (inconsistent), then catches up (eventually consistent)
#
# Usage:  ./scripts/e2e_iteration2.sh
#         S2_DELAY=5 ./scripts/e2e_iteration2.sh
set -euo pipefail
cd "$(dirname "$0")/.."

export S1_DELAY=0 S2_DELAY="${S2_DELAY:-10}"
# A slow secondary is not a failed one here: give each attempt longer than the delay.
export REPLICATION_TIMEOUT=$(( S2_DELAY + 5 ))
MASTER=http://localhost:8000 SECONDARY1=http://localhost:8001 SECONDARY2=http://localhost:8002

fail() { echo "FAIL: $*" >&2; exit 1; }
post() {  # post <message> <w> -> prints the request time in seconds
  curl -sf -o /dev/null -w '%{time_total}' -X POST "$MASTER/messages" \
    -H 'Content-Type: application/json' -d "{\"message\": \"$1\", \"w\": $2}"
}
fast() { awk -v t="$1" 'BEGIN { exit !(t < 1) }'; }
list() { curl -sf "$1/messages"; }

docker compose up --build -d
trap 'docker compose logs --no-color > e2e_iteration2.log; docker compose down' EXIT

echo "Waiting for nodes..."
for url in "$MASTER" "$SECONDARY1" "$SECONDARY2"; do
  for _ in $(seq 1 30); do curl -sf "$url/messages" >/dev/null && break; sleep 1; done
  curl -sf "$url/messages" >/dev/null || fail "$url is not responding"
done

ALL='[{"id":1,"message":"Msg1"},{"id":2,"message":"Msg2"},{"id":3,"message":"Msg3"},{"id":4,"message":"Msg4"}]'
FIRST3='[{"id":1,"message":"Msg1"},{"id":2,"message":"Msg2"},{"id":3,"message":"Msg3"}]'
echo "S2 delay: ${S2_DELAY}s"

t=$(post Msg1 1); echo "Msg1 w=1 -> ${t}s"; fast "$t" || fail "Msg1 (w=1) was blocked"
t=$(post Msg2 2); echo "Msg2 w=2 -> ${t}s"; fast "$t" || fail "Msg2 (w=2) was blocked"

msg3_time=$(mktemp)
post Msg3 3 > "$msg3_time" &   # blocks until S2 ACKs
msg3_pid=$!
sleep 0.3

t=$(post Msg4 1); echo "Msg4 w=1 -> ${t}s (while Msg3 is still waiting)"
fast "$t" || fail "Msg4 (w=1) was blocked by Msg3"
kill -0 "$msg3_pid" 2>/dev/null || fail "Msg3 (w=3) returned before S2 ACKed"

echo "M  -> $(list "$MASTER")";     [[ "$(list "$MASTER")" == "$ALL" ]] || fail "master is missing messages"
echo "S1 -> $(list "$SECONDARY1")"; [[ "$(list "$SECONDARY1")" == "$ALL" ]] || fail "S1 is missing messages"
echo "S2 -> $(list "$SECONDARY2")   (lagging behind: inconsistent for now)"
[[ "$(list "$SECONDARY2")" == "[]" ]] || fail "S2 should not have anything yet"

wait "$msg3_pid" || fail "Msg3 failed"
t=$(cat "$msg3_time"); rm -f "$msg3_time"
echo "Msg3 w=3 -> ${t}s"
awk -v t="$t" -v d="$S2_DELAY" 'BEGIN { exit !(t >= d - 1 && t < d + 1) }' \
  || fail "Msg3 took ${t}s, expected ~${S2_DELAY}s"

s2=$(list "$SECONDARY2"); echo "S2 -> $s2"
[[ "$s2" == "$FIRST3" || "$s2" == "$ALL" ]] || fail "S2 must have Msg1..Msg3 once Msg3 is ACKed"

sleep 1
s2=$(list "$SECONDARY2"); echo "S2 -> $s2   (caught up: eventually consistent)"
[[ "$s2" == "$ALL" ]] || fail "S2 did not catch up"

echo "PASS"
