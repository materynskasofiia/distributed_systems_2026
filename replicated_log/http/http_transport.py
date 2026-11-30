from __future__ import annotations

from typing import Optional

import httpx

from replicated_log.core.models import Ack, Message
from replicated_log.core.transport import PermanentDeliveryError


class HttpTransport:
    """Real transport: POSTs the message to `<secondary base URL>/replicate`;
    heartbeats are `GET <secondary base URL>/health`.

    The ACK is a 2xx response `{"ack": <message id>, "boot_id": ...}`; the id is checked
    so an ACK is never matched to the wrong message. Secondary ids are their base URLs,
    e.g. http://secondary1:8000.

    One call = one attempt. Timeouts and retries are the master's job (RetryPolicy);
    connection errors and 5xx simply raise and get retried, 4xx raises
    PermanentDeliveryError because sending the same request again can't help.
    """

    def __init__(self, client: Optional[httpx.AsyncClient] = None) -> None:
        self._client = client

    def _get_client(self) -> httpx.AsyncClient:
        # Created lazily so it is bound to the running event loop. No client-level
        # timeout: the master bounds every attempt itself.
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=None)
        return self._client

    async def replicate(self, source: str, target: str, message: Message) -> Ack:
        response = await self._get_client().post(
            f"{target.rstrip('/')}/replicate",
            json=message.to_dict(),
            headers={"X-Source-Node": source},
        )
        if 400 <= response.status_code < 500:
            raise PermanentDeliveryError(
                f"{target} rejected #{message.id}: HTTP {response.status_code} {response.text}")
        response.raise_for_status()  # 5xx: temporary, retried
        body = response.json()
        if body.get("ack") != message.id:
            raise RuntimeError(f"{target} acknowledged {body.get('ack')!r}, expected {message.id}")
        return Ack(message_id=message.id, boot_id=str(body["boot_id"]))

    async def heartbeat(self, source: str, target: str) -> str:
        response = await self._get_client().get(
            f"{target.rstrip('/')}/health", headers={"X-Source-Node": source})
        response.raise_for_status()
        return str(response.json()["boot_id"])

    async def aclose(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None
