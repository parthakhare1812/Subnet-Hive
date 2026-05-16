"""
core/connection_pool.py
───────────────────────
Async connection pool with exponential backoff reconnection.

Each node uses this pool to maintain a persistent, auto-healing
TCP connection to the router. If the router drops the connection
(restart, overload, etc.), the pool reconnects transparently.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


import asyncio
import logging
import time
from typing import Optional

from config.hive_config import (
    MAX_RECONNECT_ATTEMPTS,
    RECONNECT_BACKOFF_S,
    ROUTER_HOST,
    ROUTER_PORT,
)
from core.packet import Packet, read_packet, write_packet
from core.protocol import (
    Connection,
    ConnectionState,
    perform_client_handshake,
)

log = logging.getLogger(__name__)


class ConnectionPool:
    """
    Managed connection from a node to the router.

    Usage:
        pool = ConnectionPool(node_id="alpha")
        await pool.connect()
        await pool.send(packet)
        packet = await pool.recv()
    """

    def __init__(
        self,
        node_id: str,
        router_host: str = ROUTER_HOST,
        router_port: int = ROUTER_PORT,
    ) -> None:
        self.node_id = node_id
        self.router_host = router_host
        self.router_port = router_port

        self._conn: Optional[Connection] = None
        self._connect_lock = asyncio.Lock()
        self._reconnect_attempts: int = 0
        self._connected_at: Optional[float] = None

    # ── Connection Management ─────────────────────────────────────────────────

    async def connect(self) -> None:
        """Establish a connection to the router with retry logic."""
        async with self._connect_lock:
            await self._connect_with_backoff()

    async def _connect_with_backoff(self) -> None:
        attempt = 0
        while attempt < MAX_RECONNECT_ATTEMPTS:
            try:
                reader, writer = await asyncio.open_connection(
                    self.router_host, self.router_port
                )
                conn = Connection(reader, writer, local_node_id=self.node_id)
                success = await perform_client_handshake(conn)
                if not success:
                    writer.close()
                    raise ConnectionError("Handshake rejected by router")

                self._conn = conn
                self._connected_at = time.time()
                self._reconnect_attempts = 0
                conn.start_heartbeat()

                log.info(
                    "[%s] Connected to router at %s:%d (session=%s)",
                    self.node_id,
                    self.router_host,
                    self.router_port,
                    conn.session_id[:8],
                )
                return

            except (ConnectionRefusedError, OSError) as exc:
                attempt += 1
                backoff = RECONNECT_BACKOFF_S * (2 ** attempt)
                log.warning(
                    "[%s] Connection failed (attempt %d/%d): %s. Retrying in %.1fs",
                    self.node_id,
                    attempt,
                    MAX_RECONNECT_ATTEMPTS,
                    exc,
                    backoff,
                )
                await asyncio.sleep(backoff)

        raise ConnectionError(
            f"[{self.node_id}] Failed to connect after {MAX_RECONNECT_ATTEMPTS} attempts"
        )

    async def ensure_connected(self) -> Connection:
        """Return live connection, reconnecting if necessary."""
        if self._conn is None or self._conn.state != ConnectionState.ESTABLISHED:
            log.info("[%s] Reconnecting to router...", self.node_id)
            await self.connect()
        return self._conn  # type: ignore[return-value]

    def is_connected(self) -> bool:
        return (
            self._conn is not None
            and self._conn.state == ConnectionState.ESTABLISHED
        )

    # ── Send / Receive ────────────────────────────────────────────────────────

    async def send(self, packet: Packet) -> None:
        conn = await self.ensure_connected()
        await write_packet(conn.writer, packet)

    async def recv(self) -> Packet:
        conn = await self.ensure_connected()
        try:
            return await read_packet(conn.reader)
        except asyncio.IncompleteReadError:
            log.warning("[%s] Connection closed by router", self.node_id)
            self._conn = None
            raise

    async def recv_loop(self, handler) -> None:
        """
        Continuously receive packets and pass them to `handler(packet)`.
        Auto-reconnects on disconnect.
        """
        while True:
            try:
                conn = await self.ensure_connected()
                while conn.state == ConnectionState.ESTABLISHED:
                    packet = await read_packet(conn.reader)
                    asyncio.create_task(handler(packet))
            except asyncio.IncompleteReadError:
                log.info("[%s] Router closed connection — reconnecting", self.node_id)
                self._conn = None
                await asyncio.sleep(1.0)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                log.error("[%s] recv_loop error: %s", self.node_id, exc)
                self._conn = None
                await asyncio.sleep(2.0)

    def close(self) -> None:
        if self._conn:
            self._conn.close()
        self._conn = None

    # ── Stats ─────────────────────────────────────────────────────────────────

    def uptime_s(self) -> float:
        if self._connected_at is None:
            return 0.0
        return time.time() - self._connected_at
