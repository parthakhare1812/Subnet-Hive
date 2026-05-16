"""
core/router.py
──────────────
The Subnet Hive's central TCP packet switchboard.

Responsibilities:
  1. Accept incoming TCP connections from all nodes
  2. Perform server-side handshake with each connecting node
  3. Maintain a live routing table: node_id → (reader, writer, Connection)
  4. Forward packets to their declared destination
  5. Broadcast packets when dst == "*"
  6. Emit metrics for the dashboard (packet counts, latency, node health)
  7. Detect dead nodes via heartbeat timeouts and clean up routing table

The router is single-threaded asyncio. It scales to thousands of concurrent
connections without threading overhead.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


import asyncio
import logging
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Deque, Dict, List, Optional, Tuple

from config.hive_config import (
    HEARTBEAT_INTERVAL_S,
    MAX_LOG_LINES,
    NODE_TIMEOUT_S,
    ROUTER_HOST,
    ROUTER_PORT,
    PacketType,
)
from core.packet import Packet, read_packet, write_packet
from core.protocol import (
    Connection,
    ConnectionState,
    handle_server_handshake,
)

log = logging.getLogger(__name__)


# ─── Router Metrics ───────────────────────────────────────────────────────────

@dataclass
class RouterMetrics:
    packets_routed: int = 0
    packets_dropped: int = 0
    bytes_forwarded: int = 0
    node_connections: int = 0
    node_disconnections: int = 0
    errors: int = 0
    latency_samples: Deque[float] = field(
        default_factory=lambda: deque(maxlen=1000)
    )
    per_node_packets: Dict[str, int] = field(default_factory=lambda: defaultdict(int))
    event_log: Deque[str] = field(
        default_factory=lambda: deque(maxlen=MAX_LOG_LINES)
    )

    def avg_latency_ms(self) -> float:
        if not self.latency_samples:
            return 0.0
        return sum(self.latency_samples) / len(self.latency_samples)

    def record_event(self, msg: str) -> None:
        ts = time.strftime("%H:%M:%S")
        entry = f"[{ts}] {msg}"
        self.event_log.appendleft(entry)
        log.info(msg)


# ─── Router ───────────────────────────────────────────────────────────────────

class HiveRouter:
    """
    Asyncio TCP router. Run with:

        router = HiveRouter()
        asyncio.run(router.serve())
    """

    def __init__(
        self,
        host: str = ROUTER_HOST,
        port: int = ROUTER_PORT,
    ) -> None:
        self.host = host
        self.port = port
        self.node_id = "router"

        # routing table: node_name → Connection
        self._routes: Dict[str, Connection] = {}
        self._lock = asyncio.Lock()

        self.metrics = RouterMetrics()
        self._server: Optional[asyncio.AbstractServer] = None
        self._cleanup_task: Optional[asyncio.Task] = None

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    async def serve(self) -> None:
        """Start the router and block until cancelled."""
        self._server = await asyncio.start_server(
            self._handle_connection,
            self.host,
            self.port,
        )
        self._cleanup_task = asyncio.create_task(self._cleanup_loop())

        addr = f"{self.host}:{self.port}"
        self.metrics.record_event(f"Router listening on tcp://{addr}")

        async with self._server:
            await self._server.serve_forever()

    async def shutdown(self) -> None:
        """Gracefully close all connections."""
        if self._cleanup_task:
            self._cleanup_task.cancel()
        async with self._lock:
            for conn in self._routes.values():
                conn.close()
            self._routes.clear()
        if self._server:
            self._server.close()
        self.metrics.record_event("Router shutdown complete")

    # ── Connection Handler ─────────────────────────────────────────────────────

    async def _handle_connection(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        peer = writer.get_extra_info("peername", ("?", 0))
        conn = Connection(reader, writer, local_node_id=self.node_id)

        # Handshake
        accepted = await handle_server_handshake(conn)
        if not accepted or conn.remote_node_id is None:
            writer.close()
            return

        node_name = conn.remote_node_id
        async with self._lock:
            if node_name in self._routes:
                old = self._routes[node_name]
                old.close()
                self.metrics.record_event(f"Replaced stale connection for {node_name}")
            self._routes[node_name] = conn

        self.metrics.node_connections += 1
        self.metrics.record_event(
            f"Node CONNECTED: {node_name} from {peer[0]}:{peer[1]}"
        )

        conn.start_heartbeat()

        # Read loop
        try:
            while conn.state == ConnectionState.ESTABLISHED:
                packet = await read_packet(reader)
                await self._route_packet(packet, conn)
        except asyncio.IncompleteReadError:
            pass
        except Exception as exc:
            self.metrics.errors += 1
            log.warning("Connection error for %s: %s", node_name, exc)
        finally:
            conn.close()
            async with self._lock:
                self._routes.pop(node_name, None)
            self.metrics.node_disconnections += 1
            self.metrics.record_event(f"Node DISCONNECTED: {node_name}")

    # ── Routing Logic ─────────────────────────────────────────────────────────

    async def _route_packet(self, packet: Packet, source_conn: Connection) -> None:
        """
        Forward a received packet to its declared destination(s).
        Handles unicast (dst = node_name) and broadcast (dst = "*").
        Heartbeat ACKs are handled locally.
        """
        t0 = time.monotonic()

        # Handle heartbeat locally — no forwarding needed
        if packet.packet_type == PacketType.HEARTBEAT:
            source_conn.last_heartbeat_received = time.time()
            ack = Packet.build(
                PacketType.HEARTBEAT_ACK,
                src=self.node_id,
                dst=packet.payload.src,
                body={"ts": time.time(), "echo": packet.payload.msg_id},
            )
            await write_packet(source_conn.writer, ack)
            return

        dst = packet.payload.dst

        async with self._lock:
            if dst == "*":
                # Broadcast to all connected nodes except sender
                targets: List[Connection] = [
                    c for name, c in self._routes.items()
                    if name != packet.payload.src
                    and c.state == ConnectionState.ESTABLISHED
                ]
            else:
                target = self._routes.get(dst)
                targets = [target] if target else []

        if not targets:
            self.metrics.packets_dropped += 1
            self.metrics.record_event(
                f"DROP {packet.type_name()} → {dst!r} (no route)"
            )
            return

        raw = packet.to_bytes()
        for target_conn in targets:
            try:
                target_conn.writer.write(raw)
                await target_conn.writer.drain()
                self.metrics.packets_routed += 1
                self.metrics.bytes_forwarded += len(raw)
                self.metrics.per_node_packets[packet.payload.src] += 1
            except Exception as exc:
                self.metrics.packets_dropped += 1
                log.warning(
                    "Failed to forward to %s: %s", target_conn.remote_node_id, exc
                )

        latency_ms = (time.monotonic() - t0) * 1000
        self.metrics.latency_samples.append(latency_ms)

        self.metrics.record_event(
            f"ROUTE {packet.payload.src!r:8s} → {dst!r:8s} "
            f"[{packet.type_name()}] {len(raw)}B {latency_ms:.2f}ms"
        )

    # ── Dead Node Cleanup ─────────────────────────────────────────────────────

    async def _cleanup_loop(self) -> None:
        """Periodically sweep for timed-out nodes and remove them."""
        while True:
            await asyncio.sleep(HEARTBEAT_INTERVAL_S)
            dead: List[str] = []
            async with self._lock:
                for name, conn in list(self._routes.items()):
                    if not conn.is_alive():
                        dead.append(name)

            for name in dead:
                async with self._lock:
                    conn = self._routes.pop(name, None)
                if conn:
                    conn.close()
                    self.metrics.record_event(
                        f"TIMEOUT: {name} evicted (no heartbeat for {NODE_TIMEOUT_S}s)"
                    )

    # ── Status ────────────────────────────────────────────────────────────────

    def connected_nodes(self) -> List[str]:
        return list(self._routes.keys())

    def status_dict(self) -> dict:
        return {
            "router": f"{self.host}:{self.port}",
            "nodes": self.connected_nodes(),
            "packets_routed": self.metrics.packets_routed,
            "packets_dropped": self.metrics.packets_dropped,
            "bytes_forwarded": self.metrics.bytes_forwarded,
            "avg_latency_ms": round(self.metrics.avg_latency_ms(), 3),
            "errors": self.metrics.errors,
        }
