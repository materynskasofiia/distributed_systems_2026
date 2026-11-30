"""The HTTP API and HttpTransport, wired together in-process (no network, no Docker)."""
from __future__ import annotations

import json
import time

import httpx
import pytest

from replicated_log.core.master import MasterNode
from replicated_log.core.secondary import SecondaryNode
from replicated_log.http.apps import create_master_app, create_secondary_app
from replicated_log.core.retry import RetryPolicy
from replicated_log.core.transport import PermanentDeliveryError
from replicated_log.http.http_transport import HttpTransport
from tests.helpers import eventually

FAST = RetryPolicy(attempt_timeout=0.5, initial_delay=0.05, max_delay=0.1)

S1, S2 = "http://secondary1", "http://secondary2"


async def test_post_replicates_over_http_and_blocks_on_slow_secondary():
    secondary1 = SecondaryNode("secondary1")
    secondary2 = SecondaryNode("secondary2", delay=1.0)
    s1_app, s2_app = create_secondary_app(secondary1), create_secondary_app(secondary2)

    # Route the master's outgoing HTTP calls to the in-process secondary apps.
    network = httpx.AsyncClient(mounts={
        S1: httpx.ASGITransport(app=s1_app),
        S2: httpx.ASGITransport(app=s2_app),
    })
    transport = HttpTransport(client=network)
    master_app = create_master_app(MasterNode("master", transport, [S1, S2]), transport)

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=master_app),
                                 base_url="http://master") as client:
        started = time.monotonic()
        response = await client.post("/messages", json={"message": "m1"})
        elapsed = time.monotonic() - started
        assert response.status_code == 201
        assert response.json() == {"id": 1, "message": "m1"}
        assert elapsed >= 1.0, "POST must wait for the delayed secondary's ACK"

        await client.post("/messages", json={"message": "m2"})
        expected = [{"id": 1, "message": "m1"}, {"id": 2, "message": "m2"}]
        assert (await client.get("/messages")).json() == expected

    for app in (s1_app, s2_app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                     base_url="http://s") as client:
            assert (await client.get("/messages")).json() == expected

    await transport.aclose()


async def test_post_with_w1_does_not_wait_for_slow_secondary():
    secondary = SecondaryNode("secondary1", delay=1.0)
    network = httpx.AsyncClient(mounts={S1: httpx.ASGITransport(app=create_secondary_app(secondary))})
    transport = HttpTransport(client=network)
    master = MasterNode("master", transport, [S1])

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=create_master_app(master)),
                                 base_url="http://master") as client:
        started = time.monotonic()
        response = await client.post("/messages", json={"message": "m1", "w": 1})
        assert response.status_code == 201
        assert time.monotonic() - started < 0.5
        assert secondary.list_messages() == []  # still replicating in the background

    await eventually(lambda: [m.text for m in secondary.list_messages()] == ["m1"])
    await transport.aclose()


def scripted_secondary(statuses):
    """An httpx transport answering /replicate with the given status codes in turn
    (then 200 forever); returns it with a list recording each call."""
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        status = statuses[len(calls) - 1] if len(calls) <= len(statuses) else 200
        if status != 200:
            return httpx.Response(status, text="scripted failure")
        message_id = json.loads(request.content)["id"]
        return httpx.Response(200, json={"ack": message_id, "boot_id": "b1"})

    return httpx.MockTransport(handler), calls


async def test_http_5xx_is_retried():
    mock, calls = scripted_secondary([503, 500])
    transport = HttpTransport(client=httpx.AsyncClient(transport=mock))
    master = MasterNode("master", transport, [S1], retry=FAST)
    await master.append("m1", w=2)
    assert len(calls) == 3


async def test_http_4xx_is_not_retried():
    mock, calls = scripted_secondary([422])
    transport = HttpTransport(client=httpx.AsyncClient(transport=mock))
    master = MasterNode("master", transport, [S1], retry=FAST)
    with pytest.raises(PermanentDeliveryError):
        await master.append("m1", w=2)
    assert len(calls) == 1


async def test_post_rejects_invalid_body():
    master_app = create_master_app(MasterNode("master", HttpTransport(), ["http://s1", "http://s2"]))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=master_app),
                                 base_url="http://master") as client:
        assert (await client.post("/messages", json={"text": "wrong field"})).status_code == 422
        for w in (0, 4):
            response = await client.post("/messages", json={"message": "m", "w": w})
            assert response.status_code == 422
            assert "w must be between 1 and 3" in response.json()["detail"]
        for w in (True, "2", 2.0):  # not silently converted to an int
            assert (await client.post("/messages", json={"message": "m", "w": w})).status_code == 422
        assert (await client.get("/messages")).json() == []
