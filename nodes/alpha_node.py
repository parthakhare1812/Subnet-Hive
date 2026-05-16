"""
nodes/alpha_node.py
───────────────────
Alpha Node — The Decomposer.

Alpha receives a raw user query from the client (via the router) and
breaks it into 2–4 sub-problems. Each sub-problem is then forwarded
to Beta for elaboration. Alpha acts as the entry-point coordinator.

Flow:
  Client → QUERY("How do we optimize a DHT?") → Alpha
  Alpha  → LLM(decompose)
  Alpha  → QUERY(sub1) → Beta
  Alpha  → QUERY(sub2) → Beta
  Alpha waits for all Beta responses before forwarding to Gamma.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


import asyncio
import logging
import re
from collections import defaultdict
from typing import Dict, List, Optional

from config.hive_config import ROUTER_HOST, ROUTER_PORT, PacketType
from core.packet import Packet
from nodes.base_node import BaseNode

log = logging.getLogger(__name__)

# How long to wait for Beta responses before timing out
RESPONSE_WAIT_TIMEOUT_S: float = 45.0


class AlphaNode(BaseNode):
    """
    Decomposition agent.

    Maintains a per-query 'response accumulator' — a dict mapping
    msg_id → list of Beta responses received. Once all sub-queries
    are answered, bundles and forwards to Gamma.
    """

    def __init__(
        self,
        router_host: str = ROUTER_HOST,
        router_port: int = ROUTER_PORT,
    ) -> None:
        super().__init__("alpha", router_host, router_port)

        # Track how many sub-queries Alpha sent per original msg_id
        self._sub_query_count: Dict[str, int] = {}

        # Accumulate Beta responses: msg_id → [response_body, ...]
        self._beta_responses: Dict[str, List[dict]] = defaultdict(list)

        # Futures to notify when all beta responses arrive: msg_id → Future
        self._response_futures: Dict[str, asyncio.Future] = {}

        # Map sub-query msg_ids back to original msg_id
        self._sub_to_original: Dict[str, str] = {}

        # Original query text per msg_id
        self._original_queries: Dict[str, str] = {}

    # ── Query Handler ─────────────────────────────────────────────────────────

    async def handle_query(self, packet: Packet) -> Optional[str]:
        """
        Receive a raw user query.
        Decompose it → fan out to Beta → return None (Alpha doesn't reply directly).
        """
        original_query = packet.payload.body.get("text", "")
        original_msg_id = packet.payload.msg_id
        self._original_queries[original_msg_id] = original_query

        log.info(
            "[alpha] Decomposing query: %s...",
            original_query[:80],
        )

        # ── Step 1: Decompose with LLM ───────────────────────────────────────
        sub_problems = await self._decompose(original_query)
        log.info("[alpha] Decomposed into %d sub-problems", len(sub_problems))

        if not sub_problems:
            log.warning("[alpha] Decomposition returned nothing — forwarding raw query")
            sub_problems = [original_query]

        # ── Step 2: Set up response accumulator ──────────────────────────────
        self._sub_query_count[original_msg_id] = len(sub_problems)
        loop = asyncio.get_event_loop()
        future: asyncio.Future = loop.create_future()
        self._response_futures[original_msg_id] = future

        # ── Step 3: Fan out sub-queries to Beta ───────────────────────────────
        for i, sub_problem in enumerate(sub_problems):
            sub_packet = Packet.build(
                PacketType.QUERY,
                src=self.node_id,
                dst="beta",
                body={
                    "text": sub_problem,
                    "index": i,
                    "total": len(sub_problems),
                    "original_query": original_query,
                    "original_msg_id": original_msg_id,
                },
            )
            self._sub_to_original[sub_packet.payload.msg_id] = original_msg_id
            await self._pool.send(sub_packet)
            log.debug(
                "[alpha] Sent sub-query %d/%d to beta: %s...",
                i + 1, len(sub_problems), sub_problem[:60],
            )

        # ── Step 4: Wait for all Beta responses ────────────────────────────────
        try:
            await asyncio.wait_for(future, timeout=RESPONSE_WAIT_TIMEOUT_S)
        except asyncio.TimeoutError:
            log.error(
                "[alpha] Timeout waiting for beta responses (msg_id=%s)",
                original_msg_id[:8],
            )

        # ── Step 5: Bundle and forward to Gamma ───────────────────────────────
        responses = self._beta_responses.pop(original_msg_id, [])
        await self._forward_to_gamma(original_query, responses, original_msg_id)

        # Cleanup
        self._sub_query_count.pop(original_msg_id, None)
        self._response_futures.pop(original_msg_id, None)
        self._original_queries.pop(original_msg_id, None)

        return None  # Alpha never replies directly to client

    # ── Response Handler ──────────────────────────────────────────────────────

    async def handle_response(self, packet: Packet) -> None:
        """Collect a RESPONSE from Beta."""
        body = packet.payload.body
        original_msg_id = body.get("original_msg_id") or body.get("msg_id")

        if original_msg_id is None:
            log.warning("[alpha] Received response with no original_msg_id")
            return

        self._beta_responses[original_msg_id].append(body)
        received = len(self._beta_responses[original_msg_id])
        expected = self._sub_query_count.get(original_msg_id, -1)

        log.info(
            "[alpha] Beta response %d/%d for msg_id=%s",
            received, expected, original_msg_id[:8],
        )

        if received >= expected:
            future = self._response_futures.get(original_msg_id)
            if future and not future.done():
                future.set_result(True)

    # ── LLM Decomposition ─────────────────────────────────────────────────────

    async def _decompose(self, query: str) -> List[str]:
        """Call Groq to break the query into numbered sub-problems."""
        prompt = (
            f"Break the following problem into 2–4 clearly numbered sub-problems "
            f"that can be analyzed independently:\n\n{query}\n\n"
            f"Return ONLY a numbered list. No preamble, no explanations."
        )
        raw = await self.llm_call(prompt, temperature=0.3)
        return _parse_numbered_list(raw)

    # ── Forward to Gamma ──────────────────────────────────────────────────────

    async def _forward_to_gamma(
        self,
        original_query: str,
        beta_responses: List[dict],
        original_msg_id: str,
    ) -> None:
        """Send all Beta analyses to Gamma for synthesis."""
        combined = "\n\n---\n\n".join(
            f"[Sub-analysis {i+1} from Beta]\n{r.get('text', '')}"
            for i, r in enumerate(beta_responses)
        )

        gamma_packet = Packet.build(
            PacketType.QUERY,
            src=self.node_id,
            dst="gamma",
            body={
                "text": combined,
                "original_query": original_query,
                "original_msg_id": original_msg_id,
                "source": "alpha_aggregation",
                "sub_response_count": len(beta_responses),
            },
            msg_id=original_msg_id,
        )
        await self._pool.send(gamma_packet)
        log.info(
            "[alpha] Forwarded %d beta analyses to gamma (msg_id=%s)",
            len(beta_responses), original_msg_id[:8],
        )


# ─── Helpers ──────────────────────────────────────────────────────────────────

def _parse_numbered_list(text: str) -> List[str]:
    """
    Parse a numbered list from LLM output.
    Handles formats like: "1. item", "1) item", "1: item"
    """
    lines = text.strip().splitlines()
    items = []
    for line in lines:
        line = line.strip()
        match = re.match(r"^\d+[\.\):]?\s*(.+)$", line)
        if match:
            items.append(match.group(1).strip())
    return items or [text.strip()]
