"""
nodes/base_node.py
──────────────────
Abstract base class for all Subnet Hive AI nodes.

Every concrete node (Alpha, Beta, Gamma) inherits this class.
It handles:
  - TCP connection lifecycle (connect, reconnect)
  - Packet dispatch (receive loop → handler dispatch)
  - Groq API integration for LLM inference
  - Structured packet logging
  - Graceful shutdown

Subclasses implement:
  - async handle_query(packet) → str   [process a QUERY packet]
  - async handle_response(packet)       [handle a RESPONSE from another node]
  - role-specific system prompts
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


import asyncio
import logging
import time
from abc import ABC, abstractmethod
from typing import Any, Dict, Optional

from groq import AsyncGroq

from config.hive_config import (
    GROQ_API_KEY,
    GROQ_MAX_TOKENS,
    GROQ_MODEL,
    GROQ_TEMPERATURE,
    NODE_SYSTEM_PROMPTS,
    ROUTER_HOST,
    ROUTER_PORT,
    PacketType,
)
from core.connection_pool import ConnectionPool
from core.packet import Packet

log = logging.getLogger(__name__)


class BaseNode(ABC):
    """
    Abstract Subnet Hive node.

    Subclass this and implement `handle_query` and `handle_response`.
    Then run:
        node = AlphaNode()
        asyncio.run(node.run())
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

        self._pool = ConnectionPool(node_id, router_host, router_port)
        self._groq = AsyncGroq(api_key=GROQ_API_KEY)
        self._running = False
        self._recv_task: Optional[asyncio.Task] = None
        self._stats: Dict[str, Any] = {
            "queries_received": 0,
            "responses_sent": 0,
            "llm_calls": 0,
            "errors": 0,
            "started_at": None,
        }

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    async def run(self) -> None:
        """
        Connect to the router and start the receive loop.
        Blocks until cancelled.
        """
        self._running = True
        self._stats["started_at"] = time.time()

        log.info("[%s] Starting node", self.node_id)
        await self._pool.connect()

        # Allow subclass to do setup after connection (e.g., announce to consensus)
        await self.on_start()

        log.info("[%s] Ready. Listening for packets.", self.node_id)
        await self._pool.recv_loop(self._dispatch)

    async def stop(self) -> None:
        self._running = False
        self._pool.close()
        log.info("[%s] Node stopped", self.node_id)

    async def on_start(self) -> None:
        """Hook called after connection established. Override as needed."""

    # ── Packet Dispatch ───────────────────────────────────────────────────────

    async def _dispatch(self, packet: Packet) -> None:
        """Route an incoming packet to the right handler."""
        ptype = packet.packet_type

        try:
            if ptype == PacketType.QUERY:
                self._stats["queries_received"] += 1
                await self._handle_query_safe(packet)

            elif ptype in (PacketType.RESPONSE, PacketType.RESPONSE_FINAL):
                await self.handle_response(packet)

            elif ptype == PacketType.HEARTBEAT_ACK:
                pass  # Pool handles heartbeat state; nothing to do here

            elif ptype == PacketType.VOTE_REQUEST:
                await self.handle_vote_request(packet)

            elif ptype == PacketType.LEADER_ANNOUNCE:
                await self.handle_leader_announce(packet)

            else:
                log.debug("[%s] Unhandled packet type: %s", self.node_id, packet.type_name())

        except Exception as exc:
            self._stats["errors"] += 1
            log.exception("[%s] Error dispatching %s: %s", self.node_id, packet.type_name(), exc)

    async def _handle_query_safe(self, packet: Packet) -> None:
        """Run handle_query and auto-send the response."""
        response_text = await self.handle_query(packet)
        if response_text is None:
            return

        resp_packet = Packet.build(
            PacketType.RESPONSE,
            src=self.node_id,
            dst=packet.payload.src,
            body={
                "text": response_text,
                "node": self.node_id,
                "original_query": packet.payload.body.get("text", ""),
                "msg_id": packet.payload.msg_id,
            },
            msg_id=packet.payload.msg_id,  # preserve correlation ID
        )
        await self._pool.send(resp_packet)
        self._stats["responses_sent"] += 1

        log.info(
            "[%s] Responded to %s (%d chars)",
            self.node_id,
            packet.payload.src,
            len(response_text),
        )

    # ── Abstract Interface ────────────────────────────────────────────────────

    @abstractmethod
    async def handle_query(self, packet: Packet) -> Optional[str]:
        """
        Process a QUERY packet and return a response string.
        Return None to suppress automatic response sending.
        """

    async def handle_response(self, packet: Packet) -> None:
        """Handle an incoming RESPONSE from another node. Override as needed."""
        log.debug(
            "[%s] Received RESPONSE from %s: %s...",
            self.node_id,
            packet.payload.src,
            str(packet.payload.body.get("text", ""))[:80],
        )

    async def handle_vote_request(self, packet: Packet) -> None:
        """Handle a Raft VOTE_REQUEST. Override in consensus-participating nodes."""

    async def handle_leader_announce(self, packet: Packet) -> None:
        """Handle a LEADER_ANNOUNCE. Override as needed."""

    # ── LLM Inference ─────────────────────────────────────────────────────────

    async def llm_call(
        self,
        user_message: str,
        system_prompt: Optional[str] = None,
        temperature: float = GROQ_TEMPERATURE,
        max_tokens: int = GROQ_MAX_TOKENS,
    ) -> str:
        """
        Make a Groq API call with the node's system prompt.
        Returns the assistant's text response.
        """
        self._stats["llm_calls"] += 1
        sys_prompt = system_prompt or NODE_SYSTEM_PROMPTS.get(
            self.node_id,
            "You are a helpful AI assistant in a distributed network.",
        )

        t0 = time.monotonic()
        chat_completion = await self._groq.chat.completions.create(
            model=GROQ_MODEL,
            messages=[
                {"role": "system", "content": sys_prompt},
                {"role": "user", "content": user_message},
            ],
            temperature=temperature,
            max_tokens=max_tokens,
        )
        elapsed_ms = (time.monotonic() - t0) * 1000

        result = chat_completion.choices[0].message.content or ""
        log.debug(
            "[%s] LLM call: %d tokens in %.0fms",
            self.node_id,
            chat_completion.usage.total_tokens if chat_completion.usage else 0,
            elapsed_ms,
        )
        return result

    # ── Send Helpers ──────────────────────────────────────────────────────────

    async def send_query(self, dst: str, text: str, msg_id: Optional[str] = None) -> str:
        """Helper: send a QUERY packet to another node and return msg_id."""
        packet = Packet.build(
            PacketType.QUERY,
            src=self.node_id,
            dst=dst,
            body={"text": text},
            msg_id=msg_id,
        )
        await self._pool.send(packet)
        return packet.payload.msg_id

    async def broadcast(self, text: str, packet_type: int = PacketType.QUERY) -> None:
        """Send a packet to all connected nodes."""
        packet = Packet.build(
            packet_type,
            src=self.node_id,
            dst="*",
            body={"text": text},
        )
        await self._pool.send(packet)

    # ── Status ────────────────────────────────────────────────────────────────

    def status(self) -> Dict[str, Any]:
        uptime = (
            time.time() - self._stats["started_at"]
            if self._stats["started_at"]
            else 0
        )
        return {
            "node_id": self.node_id,
            "connected": self._pool.is_connected(),
            "uptime_s": round(uptime, 1),
            **self._stats,
        }
