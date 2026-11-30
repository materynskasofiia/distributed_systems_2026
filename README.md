# Replicated Log — Iteration 3

One **master** and any number of **secondaries**. The master appends messages to an
in-memory log and replicates each one to every secondary **in parallel**. The client
chooses how long to wait with a **write concern** `w` (tunable semi-synchronous
replication). Failed deliveries are **retried** until they succeed, so every message
reaches every secondary **exactly once**, in the **same total order**. **Heartbeats**
track each secondary's health, so retries to a secondary that is down are paused
until it comes back. Without a **quorum** (a majority of nodes reachable) the master
goes **read-only** and rejects writes.

Python 3.12 (works on 3.9+), asyncio, FastAPI, httpx. Each node runs in its own Docker container.

Earlier iterations are on the `iteration-1` (fully blocking replication) and
`iteration-2` (write concern, total order) branches.

## API

| Node      | Method & path     | Body / response |
|-----------|-------------------|-----------------|
| master    | `POST /messages`  | `{"message": "m1", "w": 2}` → `201 {"id": 1, "message": "m1"}` |
| master    | `GET /messages`   | `[{"id": 1, "message": "m1"}, ...]` |
| master    | `GET /health`     | read-write or read-only, and each secondary's status, see [Heartbeats](#heartbeats-and-get-health) |
| secondary | `GET /messages`   | same format |
| secondary | `GET /health`     | the master's heartbeat: `{"status": "ok", "boot_id": "..."}` |
| secondary | `POST /replicate` | internal (master → secondary): `{"id": 1, "message": "m1"}` → `{"ack": 1, "boot_id": "..."}` |

`POST /replicate` is internal by convention: it's how the master replicates and isn't
part of the client API, but it isn't blocked. Clients only write through the master.

### Write concern `w`

`w` is how many nodes, **the master included**, must have the message before the master
replies. The master waits for `w - 1` secondary ACKs, from whichever secondaries answer
first.

| `w` | The master replies after… |
|-----|---------------------------|
| `1` | storing it itself; replication continues in the background |
| `2` | the first secondary ACKs (any one) |
| `3` | both secondaries ACK |
| omitted | all secondaries ACK (iteration 1 behaviour) |

Valid values are integers from `1` to `1 + number of secondaries`; anything else
(including `true`, `"2"` or `2.0`) gets `422`. Slower replications are never cancelled.
Clients don't block each other: a `w=1` append returns immediately even while a `w=3`
append is still waiting.

### Retries

A delivery that fails is retried until the secondary ACKs it: connection refused,
an unknown host (a container that isn't started yet), HTTP 5xx, or no ACK within the
attempt's timeout (e.g. a paused container). So if a secondary that `w` needs is
down, the client waits until it comes back, and other clients are not affected. The
pause between attempts grows exponentially (0.5s, 1s, 2s, … capped at
`RETRY_MAX_DELAY`), with random jitter so retries don't all fire at once. A 4xx answer
can't be fixed by sending the same request again, so it is not retried; it fails the
append only when `w` can no longer be met.

The timeout is **adaptive**: the first attempt waits `REPLICATION_TIMEOUT`, and every
retry waits twice as long as the one before, up to `REPLICATION_TIMEOUT_MAX` (5s, 10s,
20s, 30s, …). A timed-out attempt is not cancelled on the secondary, it keeps running
there. So with a fixed timeout, a secondary that is alive but slower than the timeout
would get more and more copies of the same message. With a growing timeout, a few
attempts are enough to outlast its delay. Deduplication makes the copies that do
arrive harmless.

### Exactly once and total order

The master gives every message a sequential `id` (1, 2, 3, …), and the ACK carries it.
A retry after a timeout may deliver a message the secondary already has (only the ACK
was lost or late); the secondary stores each `id` once. Messages can also arrive out
of order. A secondary stores everything it receives, ACKs it, and lists only the
gap-free prefix: with 1, 2 and 4 received it lists 1, 2, and shows 4 only after 3
arrives.

### Catching up after a restart

The log lives in memory, so a restarted secondary comes back empty. Each secondary
generates a random `boot_id` at startup and includes it in every ACK. When the master
sees a new `boot_id` from a secondary it already knew, it resends that secondary the
whole log (deduplication makes any overlap harmless). Messages a secondary missed while
it was down or paused simply arrive through their retries.

The master learns the new `boot_id` from the first heartbeat after the restart, so a
restarted secondary catches up within about a second, even if nobody is writing.

### Heartbeats and `GET /health`

Every `HEARTBEAT_INTERVAL` seconds the master sends each secondary a heartbeat
(`GET /health` on the secondary). It answers right away: `REPLICATION_DELAY` applies
only to replication, so a slow secondary is not mistaken for a dead one.

| Status      | When | Retries to it |
|-------------|------|---------------|
| `healthy`   | the last heartbeat was answered | normal |
| `suspected` | 1 to `UNHEALTHY_AFTER - 1` heartbeats missed in a row | normal |
| `unhealthy` | `UNHEALTHY_AFTER` heartbeats missed in a row | **parked**: no attempts are sent |

When a heartbeat is answered again, the secondary is `healthy`, and every parked retry
resumes at once with a fresh backoff, so messages from the outage are delivered within
about a second. Write concern is unchanged: a `w` that needs an unhealthy secondary
keeps waiting until it is back.

```bash
curl localhost:8000/health
```
```json
{"mode": "read-write", "available_nodes": 2, "quorum": 2,
 "secondaries": {
  "http://secondary1:8000": {"status": "unhealthy", "pending_messages": 2,
                             "missed_heartbeats": 3, "last_heartbeat_ago": 4.89},
  "http://secondary2:8000": {"status": "healthy", "pending_messages": 0,
                             "missed_heartbeats": 0, "last_heartbeat_ago": 0.85}}}
```

`pending_messages` is how many messages that secondary hasn't ACKed yet.
`last_heartbeat_ago` is `null` if it never answered.

### Quorum append (read-only mode)

The quorum is a majority of all nodes, the master included: 2 of 3, 3 of 5. The master
counts itself plus every secondary that is not `unhealthy`. While that is less than the
quorum, the master is **read-only**: every `POST /messages` gets `503`, even with
`w=1`, and nothing is stored. Without a majority there's no guarantee the message would
ever be replicated, so the client is told right away instead of the message going
"into the void". Reads (`GET /messages`) keep working. As soon as heartbeats bring the
count back to the quorum, writes are accepted again.

```json
503 {"detail": "read-only: no quorum (1 of 3 nodes available, 2 needed); try again later"}
```

An invalid `w` is still `422`: the request is validated first. Appends that were
accepted before the quorum was lost keep waiting for their write concern as usual.

## Run with Docker

```bash
docker compose up --build                     # secondary delays default to 2s and 4s
S1_DELAY=0 S2_DELAY=0 docker compose up --build
docker compose up -d master secondary1        # start S2 later: docker compose up -d secondary2
```

Published ports (bound to `127.0.0.1`, so only this machine can reach them): master
`8000`, secondary1 `8001`, secondary2 `8002`.

```bash
time curl -X POST localhost:8000/messages -H 'Content-Type: application/json' -d '{"message": "m1", "w": 1}'
curl localhost:8000/messages
curl localhost:8001/messages
curl localhost:8002/messages
```

To simulate failures: `docker compose pause secondary1` / `unpause` (the node keeps its
memory but stops answering), `docker compose stop secondary1` / `start` or
`docker compose restart secondary1` (memory is lost). `docker compose logs -f` shows each
send, ACK, failed attempt, retry pause, health change and parked retry.

### Configuration (environment variables)

| Variable              | Node      | Meaning |
|-----------------------|-----------|---------|
| `ROLE`                | both      | `master` or `secondary` |
| `NODE_ID`             | both      | name used in logs |
| `PORT`                | both      | HTTP port (default `8000`) |
| `SECONDARIES`         | master    | comma-separated base URLs of the secondaries |
| `REPLICATION_TIMEOUT` | master    | timeout of the first attempt, seconds; doubles on every retry (default `5`) |
| `REPLICATION_TIMEOUT_MAX` | master | cap for the growing timeout, seconds (default `30`) |
| `RETRY_INITIAL_DELAY` | master    | pause before the first retry, seconds (default `0.5`) |
| `RETRY_MAX_DELAY`     | master    | cap for the growing pause between retries, seconds (default `10`) |
| `HEARTBEAT_INTERVAL`  | master    | seconds between heartbeats to each secondary (default `1`) |
| `HEARTBEAT_TIMEOUT`   | master    | seconds to wait for a heartbeat answer (default `1`) |
| `UNHEALTHY_AFTER`     | master    | missed heartbeats in a row before a secondary is unhealthy (default `3`) |
| `REPLICATION_DELAY`   | secondary | artificial sleep before ACK, seconds (default `0`) |
| `LOG_LEVEL`           | both      | default `INFO` |

`REPLICATION_TIMEOUT_MAX` must be longer than any `REPLICATION_DELAY`: a secondary that
always answers later than that is treated as unresponsive, and its attempts keep
timing out.

To add a secondary, add another service to `docker-compose.yml` and its URL to `SECONDARIES`.

## Tests

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
.venv/bin/pytest
```

The test harness `tests/harness/mocked_transport.py` is an in-process transport that
simulates network faults:

- `set_delay(src, dst, s)` / `remove_delay(src, dst)`;
- `reorder_messages(src, dst, messages_count=2)`, which holds the next N messages on a
  link and delivers them in reverse order;
- `drop_message(src, dst)` / `remove_drop(src, dst)`, which loses every message on a link
  (it never arrives and is never ACKed, so the master only notices through its timeout).

As on a real network, a message that is already on its way keeps going even if the
master stops waiting for it, so a delayed message still arrives late. The fault
injection lives only in tests; production code has none.

- `tests/test_iteration1.py`: blocking, parallel replication. It runs the harness scenario
  from the task: 5s/6s delays give ~6s, not ~11s.
- `tests/test_iteration2.py`:
  - the acceptance scenario on the harness;
  - the reorder scenarios;
  - `w=2` returning after the faster secondary;
  - `w=1` replicating in the background;
  - failing secondaries within the write concern;
  - invalid `w`;
  - hiding messages after a gap.
- `tests/test_iteration3.py`:
  - the task's three scenarios: retry with a dropped link, retry + deduplication with a
    slow secondary, and total order with a dropped m3;
  - the self-check acceptance test (S2 unreachable at first);
  - catch-up after a secondary restarts;
  - no retries on a permanent rejection, and none after shutdown;
  - the adaptive timeout limiting the copies sent to a slow secondary;
  - backoff and timeout growth.
- `tests/test_heartbeats.py`:
  - healthy → suspected → unhealthy when heartbeats are lost, and back;
  - a slow secondary stays healthy;
  - no retries while unhealthy, quick delivery after recovery;
  - a `w=3` append waiting through an outage;
  - an idle restarted secondary catching up with no new write;
  - `GET /health` over HTTP.
- `tests/test_quorum.py`:
  - the quorum is a majority of all nodes;
  - one secondary down keeps the quorum;
  - both down: every `w` is rejected and nothing is stored;
  - writes resume once a secondary is back;
  - `503` and read-only `/health` over HTTP;
  - without heartbeats the master stays read-write.
- `tests/test_http_api.py`: the real HTTP apps and `HttpTransport`, wired in-process,
  including 5xx being retried and 4xx not.

End-to-end against the Docker containers, with curl:

```bash
./scripts/e2e_iteration1.sh   # all-ACK replication; each POST takes ~max(S1, S2) delay
./scripts/e2e_iteration2.sh   # the iteration 2 acceptance test, S2 delayed 10s
./scripts/e2e_iteration3.sh   # self-check, docker pause, docker restart, heartbeats, read-only
```

`e2e_iteration3.sh` runs:

1. **Self-check:** only M and S1 are started. Msg1 `w=1`, Msg2 `w=2` and Msg4 `w=1` return
   immediately, while Msg3 `w=3` waits. After S2 starts, Msg3 returns and S2 lists all 4.
2. **`docker pause` S1:** a `w=3` append waits and a `w=1` one doesn't. `/health` shows
   S1 as `unhealthy`, and the master sends it nothing for 6s (retries parked). After
   `unpause`, everything is delivered.
3. **`docker restart` S2:** it catches up with the whole log through heartbeats, before
   any new write.
4. **`docker pause` S1 and S2:** the master goes read-only and answers `503` to a `w=1`
   write, while `GET /messages` still works. After `unpause`, writes are accepted again.

## Layout

```
replicated_log/
  core/        models, Transport protocol, RetryPolicy, HealthMonitor, MasterNode,
               SecondaryNode  (no HTTP)
  http/        HttpTransport, FastAPI apps
  main.py      entry point; ROLE picks master or secondary
tests/harness/ MockedTransport (test-only fault injection)
```

`MasterNode` takes a `Transport`, so the same replication logic runs over HTTP in
production and over `MockedTransport` in tests. Replication waits through
`wait_for_acks(tasks, needed=w - 1)`; each task retries its delivery until it is ACKed,
parking while `HealthMonitor` reports its secondary as unhealthy.
