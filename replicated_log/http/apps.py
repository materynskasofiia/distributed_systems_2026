"""HTTP APIs.

Public API
  master:     POST /messages {"message": "...", "w": 2} -> 201 {"id": 1, "message": "..."}
                  w (optional) = write concern: how many nodes, the master included, must
                  have the message before the reply. 1..1+secondaries; default: all.
              GET  /messages                      -> [{"id": 1, "message": "..."}, ...]
              POST /messages while read-only (no quorum)       -> 503 {"detail": "read-only: ..."}
              GET  /health                        -> mode (read-write | read-only), quorum,
                                                     each secondary's heartbeat status
  secondary:  GET  /messages                      -> same format
              GET  /health                        -> {"status": "ok", "boot_id": "..."}
                  (the master's heartbeat; answers at once, REPLICATION_DELAY doesn't apply)
Internal (master -> secondary; not part of the client API, by convention)
  secondary:  POST /replicate {"id": 1, "message": "..."} -> {"ack": 1, "boot_id": "..."}
"""
from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, StrictInt

from replicated_log.core.master import MasterNode, NoQuorumError
from replicated_log.core.models import Message
from replicated_log.core.secondary import SecondaryNode
from replicated_log.http.http_transport import HttpTransport


class AppendRequest(BaseModel):
    message: str
    # Write concern; None = wait for all nodes. Strict: true, "2" or 2.0 are rejected,
    # not silently converted.
    w: Optional[StrictInt] = None


class ReplicateRequest(BaseModel):
    id: int
    message: str


def create_master_app(node: MasterNode, transport: Optional[HttpTransport] = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        await node.start()  # heartbeats
        yield
        await node.close()  # stop retry loops before closing their HTTP client
        if transport is not None:
            await transport.aclose()

    app = FastAPI(title=f"Replicated log master ({node.node_id})", lifespan=lifespan)

    @app.post("/messages", status_code=201)
    async def append_message(request: AppendRequest) -> Dict[str, Any]:
        # Blocks until w nodes (the master included) have the message.
        try:
            message = await node.append(request.message, w=request.w)
        except ValueError as error:  # w out of range
            raise HTTPException(status_code=422, detail=str(error))
        except NoQuorumError as error:  # read-only mode
            raise HTTPException(status_code=503, detail=str(error))
        return message.to_dict()

    @app.get("/messages")
    async def list_messages() -> List[Dict[str, Any]]:
        return [m.to_dict() for m in node.list_messages()]

    @app.get("/health")
    async def health() -> Dict[str, Any]:
        return node.health()

    return app


def create_secondary_app(node: SecondaryNode) -> FastAPI:
    app = FastAPI(title=f"Replicated log secondary ({node.node_id})")

    @app.post("/replicate")
    async def replicate(request: ReplicateRequest) -> Dict[str, Any]:
        ack = await node.receive(Message(id=request.id, text=request.message))
        return {"ack": ack.message_id, "boot_id": ack.boot_id}

    @app.get("/messages")
    async def list_messages() -> List[Dict[str, Any]]:
        return [m.to_dict() for m in node.list_messages()]

    @app.get("/health")
    async def health() -> Dict[str, Any]:
        return {"status": "ok", "boot_id": node.boot_id}

    return app
