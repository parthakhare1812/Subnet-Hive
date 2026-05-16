"""
core/protocol.py
────────────────
Protocol state machine and handshake logic.

Connection lifecycle:
  CONNECTING → HANDSHAKING → ESTABLISHED → (HEARTBEATING) → CLOSED

The handshake sequence:
  Client → Server : HANDSHAKE  { node_id, capabilities, version }
  Server → Client : HANDSHAKE_ACK { session_id, server_id, accepted_caps }

After ESTABLISHED, both sides send periodic HEARTBEAT / HEARTBEAT_ACK pairs.
A node that misses NODE_TIMEOUT_S worth of heartbeats is considered dead.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


import asyncio
import logging
import time
import uuid
from enum import Enum, auto
from typing import Callable, Dict, Optional, Set

from config.hive_config import (
    HEARTBEAT_INTERVAL_S,
    NODE_TIMEOUT_S,
    PacketType,
)
from core.packet import Packet, Payload, read_packet, write_packet

log = logging.getLogger(__name__)


# ─── Connection State ─────────────────────────────────────────────────────────

class ConnectionState(Enum):
    CONNECTING   = auto()
    HANDSHAKING  = auto()
    ESTABLISHED  = auto()
    CLOSING      = auto()
    CLOSED       = auto()


# ─── Capabilities ─────────────────────────────────────────────────────────────

class Capability:
    COMPRESSION = "compression"
    STREAMING   = "streaming"
    CONSENSUS   = "consensus"

ALL_CAPABILITIES: Set[str] = {
    Capability.COMPRESSION,
    Capability.STREAMING,
    Capability.CONSENSUS,
}


# ─── Connection Context ───────────────────────────────────────────────────────

class Connection:
    """
    Represents one live TCP connection between two hive nodes.
    Wraps asyncio StreamReader/Writer with state machine and heartbeat tracking.
    """

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        local_node_id: str,
        remote_node_id: Optional[str] = None,
    ) -> None:
        self.reader = reader
        self.writer = writer
        self.local_node_id = local_node_id
        self.remote_node_id = remote_node_id
        self.session_id: str = str(uuid.uuid4())
        self.state: ConnectionState = ConnectionState.CONNECTING
        self.negotiated_capabilities: Set[str] = set()
        self.last_heartbeat_received: float = time.time()
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._on_packet_callbacks: list[Callable] = []

    # ── Public API ────────────────────────────────────────────────────────────

    async def send(self, packet: Packet) -> None:
        if self.state not in (ConnectionState.ESTABLISHED, ConnectionState.HANDSHAKING):
            raise RuntimeError(
                f"Cannot send in state {self.state.name}"
            )
        await write_packet(self.writer, packet)
        log.debug(
            "SEND %s → %s [%s] hdr=%s",
            self.local_node_id,
            packet.payload.dst,
            packet.type_name(),
            packet.header_hex(),
        )

    async def recv(self) -> Packet:
        packet = await read_packet(self.reader)
        log.debug(
            "RECV %s ← %s [%s]",
            self.local_node_id,
            packet.payload.src,
            packet.type_name(),
        )
        return packet

    def is_alive(self) -> bool:
        return (time.time() - self.last_heartbeat_received) < NODE_TIMEOUT_S

    def close(self) -> None:
        self.state = ConnectionState.CLOSED
        if self._heartbeat_task:
            self._heartbeat_task.cancel()
        if not self.writer.is_closing():
            self.writer.close()

    def on_packet(self, callback: Callable) -> None:
        self._on_packet_callbacks.append(callback)

    # ── Heartbeat ─────────────────────────────────────────────────────────────

    def start_heartbeat(self) -> None:
        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())

    async def _heartbeat_loop(self) -> None:
        while self.state == ConnectionState.ESTABLISHED:
            try:
                hb_packet = Packet.build(
                    PacketType.HEARTBEAT,
                    src=self.local_node_id,
                    dst=self.remote_node_id or "*",
                    body={"ts": time.time(), "session": self.session_id},
                )
                await self.send(hb_packet)
                await asyncio.sleep(HEARTBEAT_INTERVAL_S)
            except (asyncio.CancelledError, ConnectionError):
                break
            except Exception as exc:
                log.warning("Heartbeat error: %s", exc)
                break

        self.state = ConnectionState.CLOSED
        log.info("Heartbeat loop exited for session %s", self.session_id[:8])


# ─── Handshake (Client Side) ─────────────────────────────────────────────────

async def perform_client_handshake(
    conn: Connection,
    capabilities: Optional[Set[str]] = None,
) -> bool:
    """
    Initiate handshake from the connecting side.
    Returns True if server accepted the connection.
    """
    conn.state = ConnectionState.HANDSHAKING
    caps = capabilities or ALL_CAPABILITIES

    hs_packet = Packet.build(
        PacketType.HANDSHAKE,
        src=conn.local_node_id,
        dst="router",
        body={
            "node_id": conn.local_node_id,
            "capabilities": sorted(caps),
            "protocol_version": 1,
            "timestamp": time.time(),
        },
    )
    await write_packet(conn.writer, hs_packet)
    log.info("[%s] Handshake sent", conn.local_node_id)

    try:
        ack = await asyncio.wait_for(read_packet(conn.reader), timeout=5.0)
    except asyncio.TimeoutError:
        log.error("[%s] Handshake ACK timeout", conn.local_node_id)
        conn.state = ConnectionState.CLOSED
        return False

    if ack.packet_type != PacketType.HANDSHAKE_ACK:
        log.error("[%s] Expected HANDSHAKE_ACK, got %s", conn.local_node_id, ack.type_name())
        conn.state = ConnectionState.CLOSED
        return False

    body = ack.payload.body
    if not body.get("accepted", False):
        log.error("[%s] Handshake rejected: %s", conn.local_node_id, body.get("reason"))
        conn.state = ConnectionState.CLOSED
        return False

    conn.remote_node_id = body.get("server_id", ack.payload.src)
    conn.session_id = body.get("session_id", conn.session_id)
    conn.negotiated_capabilities = set(body.get("accepted_caps", []))
    conn.state = ConnectionState.ESTABLISHED
    conn.last_heartbeat_received = time.time()

    log.info(
        "[%s] ESTABLISHED session=%s caps=%s",
        conn.local_node_id,
        conn.session_id[:8],
        conn.negotiated_capabilities,
    )
    return True


# ─── Handshake (Server Side) ─────────────────────────────────────────────────

async def handle_server_handshake(
    conn: Connection,
    known_nodes: Optional[Dict[str, str]] = None,
) -> bool:
    """
    Handle an incoming handshake request on the server side.
    Returns True if the client was accepted.
    """
    conn.state = ConnectionState.HANDSHAKING

    try:
        hs = await asyncio.wait_for(read_packet(conn.reader), timeout=5.0)
    except asyncio.TimeoutError:
        log.warning("Handshake timeout from unknown client")
        return False

    if hs.packet_type != PacketType.HANDSHAKE:
        log.warning("Expected HANDSHAKE, got %s", hs.type_name())
        return False

    body = hs.payload.body
    client_id: str = body.get("node_id", hs.payload.src)
    client_caps: Set[str] = set(body.get("capabilities", []))
    accepted_caps = client_caps & ALL_CAPABILITIES

    conn.remote_node_id = client_id

    ack_packet = Packet.build(
        PacketType.HANDSHAKE_ACK,
        src=conn.local_node_id,
        dst=client_id,
        body={
            "accepted": True,
            "session_id": conn.session_id,
            "server_id": conn.local_node_id,
            "accepted_caps": sorted(accepted_caps),
            "timestamp": time.time(),
        },
    )
    await write_packet(conn.writer, ack_packet)

    conn.negotiated_capabilities = accepted_caps
    conn.state = ConnectionState.ESTABLISHED
    conn.last_heartbeat_received = time.time()

    log.info(
        "[%s] Accepted connection from %s session=%s",
        conn.local_node_id,
        client_id,
        conn.session_id[:8],
    )
    return True
