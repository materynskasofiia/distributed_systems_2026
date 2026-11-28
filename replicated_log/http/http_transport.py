from __future__ import annotations

from typing import Optional

import httpx

from replicated_log.core.models import Message


class HttpTransport:
    """Real transport: POSTs the message to `<secondary base URL>/replicate`.

    The ACK is a 2xx response `{"ack": <message id>}`; the id is checked so an ACK is
    never matched to the wrong message. Secondary ids are their base URLs, e.g.
    http://secondary1:8000.
    """

    def __init__(self, timeout: Optional[float] = 60.0,
                 client: Optional[httpx.AsyncClient] = None) -> None:
        self._timeout = timeout
        self._client = client

    def _get_client(self) -> httpx.AsyncClient:
        # Created lazily so it is bound to the running event loop.
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=self._timeout)
        return self._client

    async def replicate(self, source: str, target: str, message: Message) -> None:
        response = await self._get_client().post(
            f"{target.rstrip('/')}/replicate",
            json=message.to_dict(),
            headers={"X-Source-Node": source},
        )
        response.raise_for_status()
        acked = response.json().get("ack")
        if acked != message.id:
            raise RuntimeError(f"{target} acknowledged {acked!r}, expected {message.id}")

    async def aclose(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None
