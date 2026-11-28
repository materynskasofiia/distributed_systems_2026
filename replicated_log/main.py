"""Entry point. One image, two roles, configured with environment variables:

  ROLE               master | secondary                      (required)
  NODE_ID            name used in logs                       (default: ROLE)
  PORT               HTTP port                               (default: 8000)
  SECONDARIES        master only: comma-separated base URLs, e.g.
                     http://secondary1:8000,http://secondary2:8000
  REPLICATION_DELAY  secondary only: seconds to sleep before ACK (default: 0)
  REPLICATION_TIMEOUT master only: HTTP timeout per replication call (default: 60)
  LOG_LEVEL          default: INFO
"""
from __future__ import annotations

import logging
import os
import sys

import uvicorn

from replicated_log.core.master import MasterNode
from replicated_log.core.secondary import SecondaryNode
from replicated_log.http.apps import create_master_app, create_secondary_app
from replicated_log.http.http_transport import HttpTransport

LOG_FORMAT = "%(asctime)s.%(msecs)03d %(levelname)-5s %(name)s | %(message)s"


def build_app():
    role = os.environ.get("ROLE", "").lower()
    node_id = os.environ.get("NODE_ID", role)

    if role == "master":
        secondaries = [s.strip() for s in os.environ.get("SECONDARIES", "").split(",") if s.strip()]
        transport = HttpTransport(timeout=float(os.environ.get("REPLICATION_TIMEOUT", "60")))
        node = MasterNode(node_id, transport, secondaries)
        logging.getLogger("replicated_log").info("starting master %s, secondaries=%s", node_id, secondaries)
        return create_master_app(node, transport)

    if role == "secondary":
        delay = float(os.environ.get("REPLICATION_DELAY", "0"))
        node = SecondaryNode(node_id, delay=delay)
        logging.getLogger("replicated_log").info("starting secondary %s, delay=%.1fs", node_id, delay)
        return create_secondary_app(node)

    sys.exit("ROLE must be 'master' or 'secondary'")


def main() -> None:
    level = os.environ.get("LOG_LEVEL", "INFO").upper()
    logging.basicConfig(level=level, format=LOG_FORMAT, datefmt="%H:%M:%S", stream=sys.stdout)
    logging.getLogger("httpx").setLevel(logging.WARNING)  # our own logs already cover each call
    app = build_app()
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8000")),
                log_level=level.lower())


if __name__ == "__main__":
    main()
