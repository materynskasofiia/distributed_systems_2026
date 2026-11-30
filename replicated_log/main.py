"""Entry point. One image, two roles, configured with environment variables:

  ROLE               master | secondary                      (required)
  NODE_ID            name used in logs                       (default: ROLE)
  PORT               HTTP port                               (default: 8000)
  SECONDARIES        master only: comma-separated base URLs, e.g.
                     http://secondary1:8000,http://secondary2:8000
  REPLICATION_DELAY  secondary only: seconds to sleep before ACK (default: 0)
  REPLICATION_TIMEOUT master only: timeout of the first attempt to deliver a message,
                     seconds (default: 5). It doubles on every retry, up to
  REPLICATION_TIMEOUT_MAX                                       (default: 30)
  RETRY_INITIAL_DELAY master only: pause before the first retry (default: 0.5)
  RETRY_MAX_DELAY    master only: cap for the growing pause between retries (default: 10)
  HEARTBEAT_INTERVAL master only: seconds between heartbeats to each secondary (default: 1)
  HEARTBEAT_TIMEOUT  master only: seconds to wait for a heartbeat answer (default: 1)
  UNHEALTHY_AFTER    master only: missed heartbeats in a row before a secondary is
                     Unhealthy and retries to it are parked (default: 3)
  LOG_LEVEL          default: INFO
"""
from __future__ import annotations

import logging
import os
import sys

import uvicorn

from replicated_log.core.health import HeartbeatPolicy
from replicated_log.core.master import MasterNode
from replicated_log.core.retry import RetryPolicy
from replicated_log.core.secondary import SecondaryNode
from replicated_log.http.apps import create_master_app, create_secondary_app
from replicated_log.http.http_transport import HttpTransport

LOG_FORMAT = "%(asctime)s.%(msecs)03d %(levelname)-5s %(name)s | %(message)s"


def build_app():
    role = os.environ.get("ROLE", "").lower()
    node_id = os.environ.get("NODE_ID", role)

    if role == "master":
        secondaries = [s.strip() for s in os.environ.get("SECONDARIES", "").split(",") if s.strip()]
        retry = RetryPolicy(
            attempt_timeout=float(os.environ.get("REPLICATION_TIMEOUT", "5")),
            max_attempt_timeout=float(os.environ.get("REPLICATION_TIMEOUT_MAX", "30")),
            initial_delay=float(os.environ.get("RETRY_INITIAL_DELAY", "0.5")),
            max_delay=float(os.environ.get("RETRY_MAX_DELAY", "10")),
        )
        heartbeat = HeartbeatPolicy(
            interval=float(os.environ.get("HEARTBEAT_INTERVAL", "1")),
            timeout=float(os.environ.get("HEARTBEAT_TIMEOUT", "1")),
            unhealthy_after=int(os.environ.get("UNHEALTHY_AFTER", "3")),
        )
        transport = HttpTransport()
        node = MasterNode(node_id, transport, secondaries, retry=retry, heartbeat=heartbeat)
        logging.getLogger("replicated_log").info("starting master %s, secondaries=%s, %s, %s",
                                                 node_id, secondaries, retry, heartbeat)
        return create_master_app(node, transport)

    if role == "secondary":
        delay = float(os.environ.get("REPLICATION_DELAY", "0"))
        node = SecondaryNode(node_id, delay=delay)
        logging.getLogger("replicated_log").info("starting secondary %s, delay=%.1fs, boot id %s",
                                                 node_id, delay, node.boot_id)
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
