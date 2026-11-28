# Replicated Log — Iteration 1

One **master** and any number of **secondaries**. The master appends messages to an
in-memory log and replicates each one to every secondary **in parallel**, replying to the
client only after **all** secondaries have acknowledged it (blocking replication).

Python 3.12 (works on 3.9+), asyncio, FastAPI, httpx. Each node runs in its own Docker container.

## API

| Node      | Method & path     | Body / response |
|-----------|-------------------|-----------------|
| master    | `POST /messages`  | `{"message": "m1"}` → `201 {"id": 1, "message": "m1"}`, returned after all ACKs |
| master    | `GET /messages`   | `[{"id": 1, "message": "m1"}, ...]` |
| secondary | `GET /messages`   | same format |
| secondary | `POST /replicate` | internal (master → secondary): `{"id": 1, "message": "m1"}` → `{"ack": 1}` |

The master gives every message a sequential `id`. Secondaries store messages by `id`
and list them in that order. The ACK carries the message id, and the master checks it.

`POST /replicate` is internal by convention: it's how the master replicates and isn't
part of the client API, but it isn't blocked. Clients only write through the master.

## Run with Docker

```bash
docker compose up --build                     # secondary delays default to 2s and 4s
S1_DELAY=5 S2_DELAY=6 docker compose up --build
```

Published ports (bound to `127.0.0.1`, so only this machine can reach them): master
`8000`, secondary1 `8001`, secondary2 `8002`.

```bash
time curl -X POST localhost:8000/messages -H 'Content-Type: application/json' -d '{"message": "m1"}'
curl localhost:8000/messages
curl localhost:8001/messages
curl localhost:8002/messages
```

With delays of 2s and 4s, the POST takes ~4s: blocking (it waits for the slowest
secondary) and parallel (not 2 + 4 = 6s). `docker compose logs -f` shows each send and ACK
with timings.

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

- `tests/test_iteration1.py`: the harness scenario from the task, using
  `tests/harness/mocked_transport.py`, an in-process transport with
  `set_delay(src, dst, s)` / `remove_delay(src, dst)`. It checks that m1 blocks ~5s,
  that m2 blocks ~6s (not ~11s, so replication is parallel), that m3 doesn't block, and
  that every node has the same list. It also checks that concurrent clients don't
  serialize each other. The fault injection lives only in tests; production code has none.
- `tests/test_http_api.py`: the real HTTP apps and `HttpTransport`, wired in-process.
- `scripts/e2e_iteration1.sh`: the same scenario against the Docker containers with curl
  (`SKIP_COMPOSE=1` to run against nodes that are already running).

```bash
./scripts/e2e_iteration1.sh
```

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
`wait_for_acks(tasks, needed)`. Iteration 1 waits for all secondaries; the write
concern in iteration 2 will pass `w - 1`.
