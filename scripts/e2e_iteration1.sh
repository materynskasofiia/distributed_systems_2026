#!/usr/bin/env bash
# End-to-end check of iteration 1 against real containers.
#
# Starts master + 2 secondaries (secondary delays S1_DELAY / S2_DELAY seconds), posts
# messages, checks that each POST blocks for ~max(S1_DELAY, S2_DELAY) - i.e. replication
# is blocking AND parallel - and that all three nodes list the same messages.
#
# Usage:  ./scripts/e2e_iteration1.sh
#         S1_DELAY=5 S2_DELAY=6 ./scripts/e2e_iteration1.sh
#         SKIP_COMPOSE=1 ./scripts/e2e_iteration1.sh   # nodes already running
set -euo pipefail
cd "$(dirname "$0")/.."

export S1_DELAY="${S1_DELAY:-2}" S2_DELAY="${S2_DELAY:-4}"
# A slow secondary is not a failed one here: give each attempt longer than the delays.
export REPLICATION_TIMEOUT=$(( (S1_DELAY > S2_DELAY ? S1_DELAY : S2_DELAY) + 5 ))
MASTER="${MASTER_URL:-http://localhost:8000}"
SECONDARY1="${SECONDARY1_URL:-http://localhost:8001}"
SECONDARY2="${SECONDARY2_URL:-http://localhost:8002}"
EXPECTED=$(( S1_DELAY > S2_DELAY ? S1_DELAY : S2_DELAY ))
SUM=$(( S1_DELAY + S2_DELAY ))

fail() { echo "FAIL: $*" >&2; exit 1; }

if [[ -z "${SKIP_COMPOSE:-}" ]]; then
  docker compose up --build -d
  trap 'docker compose logs --no-color > e2e_iteration1.log; docker compose down' EXIT
fi

echo "Waiting for nodes..."
for url in "$MASTER" "$SECONDARY1" "$SECONDARY2"; do
  for _ in $(seq 1 30); do curl -sf "$url/messages" >/dev/null && break; sleep 1; done
  curl -sf "$url/messages" >/dev/null || fail "$url is not responding"
done

echo "Secondary delays: ${S1_DELAY}s and ${S2_DELAY}s -> each POST should take ~${EXPECTED}s (sequential would be ~${SUM}s)"
for msg in m1 m2 m3; do
  elapsed=$(curl -sf -o /dev/null -w '%{time_total}' -X POST "$MASTER/messages" \
    -H 'Content-Type: application/json' -d "{\"message\": \"$msg\"}") || fail "POST $msg failed"
  echo "POST $msg -> ${elapsed}s"
  awk -v t="$elapsed" -v lo="$EXPECTED" 'BEGIN { exit !(t >= lo - 0.1 && t < lo + 1) }' \
    || fail "POST $msg took ${elapsed}s, expected ~${EXPECTED}s"
done

expected='[{"id":1,"message":"m1"},{"id":2,"message":"m2"},{"id":3,"message":"m3"}]'
for url in "$MASTER" "$SECONDARY1" "$SECONDARY2"; do
  got=$(curl -sf "$url/messages")
  echo "GET $url/messages -> $got"
  [[ "$got" == "$expected" ]] || fail "unexpected messages on $url"
done

echo "PASS"
