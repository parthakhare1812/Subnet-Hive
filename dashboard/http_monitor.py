"""
dashboard/http_monitor.py
──────────────────────────
Lightweight aiohttp server that exposes hive metrics over HTTP.

The terminal dashboard polls this every 500ms.
External tools (Grafana, curl, scripts) can also consume it.

Endpoints:
  GET /         → 200 OK (health check)
  GET /metrics  → JSON metrics blob
  GET /status   → Human-readable status
  GET /events   → Recent packet events (NDJSON stream or JSON array)

Design: the monitor is passed a live reference to the router's
metrics object and reads it on demand — no extra state duplication.
"""

from __future__ import annotations

import json
import logging
import os
import sys
import time
from typing import TYPE_CHECKING, List, Optional

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from aiohttp import web

from config.hive_config import DASHBOARD_HOST, DASHBOARD_HTTP_PORT

if TYPE_CHECKING:
    from core.router import RouterMetrics

log = logging.getLogger(__name__)


class HiveMonitor:
    """
    HTTP server wrapping the router's live metrics.

    Usage:
        monitor = HiveMonitor(router_metrics=router.metrics, router=router)
        asyncio.create_task(monitor.serve())
    """

    def __init__(
        self,
        router_metrics,
        router,
        host: str = DASHBOARD_HOST,
        port: int = DASHBOARD_HTTP_PORT,
    ) -> None:
        self._metrics = router_metrics
        self._router = router
        self.host = host
        self.port = port
        self._app = web.Application()
        self._setup_routes()
        self._start_time = time.time()

    def _setup_routes(self) -> None:
        self._app.router.add_get("/", self._health)
        self._app.router.add_get("/metrics", self._get_metrics)
        self._app.router.add_get("/status", self._get_status)
        self._app.router.add_get("/events", self._get_events)

    # ── Route Handlers ────────────────────────────────────────────────────────

    async def _health(self, request: web.Request) -> web.Response:
        return web.Response(text="OK", status=200)

    async def _get_metrics(self, request: web.Request) -> web.Response:
        m = self._metrics
        payload = {
            "timestamp": time.time(),
            "uptime_s": round(time.time() - self._start_time, 1),
            "router": {
                "packets_routed": m.packets_routed,
                "packets_dropped": m.packets_dropped,
                "bytes_forwarded": m.bytes_forwarded,
                "avg_latency_ms": round(m.avg_latency_ms(), 3),
                "errors": m.errors,
                "node_connections": m.node_connections,
                "node_disconnections": m.node_disconnections,
                "per_node_packets": dict(m.per_node_packets),
            },
            "nodes_alive": self._router.connected_nodes(),
            "recent_events": list(m.event_log)[:50],
        }
        return web.json_response(payload)

    async def _get_status(self, request: web.Request) -> web.Response:
        status = self._router.status_dict()
        lines = [
            "=== Subnet Hive Router Status ===",
            f"Router   : {status['router']}",
            f"Nodes    : {', '.join(status['nodes']) or 'none'}",
            f"Routed   : {status['packets_routed']:,} packets",
            f"Dropped  : {status['packets_dropped']:,} packets",
            f"Latency  : {status['avg_latency_ms']}ms avg",
            f"Bytes    : {status['bytes_forwarded']:,} bytes forwarded",
            f"Errors   : {status['errors']}",
            f"Uptime   : {round(time.time() - self._start_time, 1)}s",
        ]
        return web.Response(text="\n".join(lines), content_type="text/plain")

    async def _get_events(self, request: web.Request) -> web.Response:
        """Return recent events as a JSON array."""
        events = list(self._metrics.event_log)
        return web.json_response(events)

    # ── Server Lifecycle ──────────────────────────────────────────────────────

    async def serve(self) -> None:
        runner = web.AppRunner(self._app)
        await runner.setup()
        site = web.TCPSite(runner, self.host, self.port)
        await site.start()
        log.info("HTTP monitor serving at http://%s:%d", self.host, self.port)
