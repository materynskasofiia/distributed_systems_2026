# Replicated Log — Iteration 2

One **master** and any number of **secondaries**. The master appends messages to an
in-memory log and replicates each one to every secondary **in parallel**. The client
chooses how long to wait with a **write concern** `w` (tunable semi-synchronous
replication), and every node lists messages in the **same total order**.

Python 3.12 (works on 3.9+), asyncio, FastAPI, httpx. Each node runs in its own Docker container.

Iteration 1 (fully blocking replication) is on the `iteration-1` branch.

## API

| Node      | Method & path     | Body / response |
|-----------|-------------------|-----------------|
| master    | `POST /messages`  | `{"message": "m1", "w": 2}` → `201 {"id": 1, "message": "m1"}` |
| master    | `GET /messages`   | `[{"id": 1, "message": "m1"}, ...]` |
| secondary | `GET /messages`   | same format |
| secondary | `POST /replicate` | internal (master → secondary): `{"id": 1, "message": "m1"}` → `{"ack": 1}` |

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
(including `true`, `"2"` or `2.0`) gets `422`. A failing secondary only fails the append
when `w` can no longer be met: with `w=2`, one failure is fine as long as another
secondary ACKs. Slower replications are never cancelled. Clients don't block each other: a `w=1` append returns
immediately even while a `w=3` append is still waiting.

### Total order

The master gives every message a sequential `id` (1, 2, 3, …), and the ACK carries it.
Messages can reach a secondary out of order (e.g. two quick `w=1` appends replicate
concurrently). A secondary stores everything it receives, ACKs it, and lists only the
gap-free prefix. With 1, 2 and 4 received it lists 1, 2, and shows 4 only after 3
arrives. Re-delivered messages are stored once.

## Run with Docker

```bash
docker compose up --build                     # secondary delays default to 2s and 4s
S1_DELAY=0 S2_DELAY=10 docker compose up --build
```

Published ports (bound to `127.0.0.1`, so only this machine can reach them): master
`8000`, secondary1 `8001`, secondary2 `8002`.

```bash
time curl -X POST localhost:8000/messages -H 'Content-Type: application/json' -d '{"message": "m1", "w": 1}'
curl localhost:8000/messages
curl localhost:8001/messages
curl localhost:8002/messages
```

`docker compose logs -f` shows each send and ACK with timings, the `w` used, and messages
held back because they arrived out of order.

### Configuration (environment variables)

| Variable              | Node      | Meaning |
|-----------------------|-----------|---------|
| `ROLE`                | both      | `master` or `secondary` |
| `NODE_ID`             | both      | name used in logs |
| `PORT`                | both      | HTTP port (default `8000`) |
| `SECONDARIES`         | master    | comma-separated base URLs of the secondaries |
| `REPLICATION_TIMEOUT` | master    | HTTP timeout per replication call, seconds (default `60`) |
| `REPLICATION_DELAY`   | secondary | artificial sleep before ACK, seconds (default `0`) |
| `LOG_LEVEL`           | both      | default `INFO` |

To add a secondary, add another service to `docker-compose.yml` and its URL to `SECONDARIES`.

## Tests

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
.venv/bin/pytest
```

The test harness `tests/harness/mocked_transport.py` is an in-process transport that
simulates network faults: `set_delay(src, dst, s)` / `remove_delay(src, dst)` and
`reorder_messages(src, dst, messages_count=2)`, which holds the next N messages on a link
and delivers them in reverse order. The fault injection lives only in tests; production
code has none.

- `tests/test_iteration1.py`: blocking, parallel replication. It runs the harness scenario
  from the task: 5s/6s delays give ~6s, not ~11s.
- `tests/test_iteration2.py`:
  - the acceptance scenario on the harness;
  - the reorder scenario (S1 receives m2 before m1 and still lists m1, m2);
  - `w=2` returning after the faster secondary;
  - `w=1` replicating in the background;
  - invalid `w`;
  - hiding messages after a gap.
- `tests/test_http_api.py`: the real HTTP apps and `HttpTransport`, wired in-process.

End-to-end against the Docker containers, with curl:

```bash
./scripts/e2e_iteration1.sh   # all-ACK replication; each POST takes ~max(S1, S2) delay
./scripts/e2e_iteration2.sh   # the iteration 2 acceptance test, S2 delayed 10s
```

`e2e_iteration2.sh` runs: Msg1 `w=1` and Msg2 `w=2` return immediately. Msg3 `w=3` waits
~10s for S2. Msg4 `w=1`, sent meanwhile, returns immediately. Meanwhile the master and S1
have all 4 while S2 has none (inconsistent). After Msg3, S2 has Msg1–Msg3, and then all 4
(eventually consistent).

## Layout

```
replicated_log/
  core/        models, Transport protocol, MasterNode, SecondaryNode  (no HTTP)
  http/        HttpTransport, FastAPI apps
  main.py      entry point; ROLE picks master or secondary
tests/harness/ MockedTransport (test-only fault injection)
```

`MasterNode` takes a `Transport`, so the same replication logic runs over HTTP in
production and over `MockedTransport` in tests. Replication waits through
`wait_for_acks(tasks, needed=w - 1)`.
