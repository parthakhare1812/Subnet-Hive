"""
nodes/gamma_node.py
───────────────────
Gamma Node — The Synthesizer & Aggregator.

Gamma is the terminal node in the reasoning pipeline:
  Alpha (decompose) → Beta (elaborate) → Gamma (synthesize) → Client

Gamma also participates in Raft leader election. If the current
Gamma node fails, another node can take over aggregation duties.

Gamma's job:
  1. Receive bundled sub-analyses from Alpha
  2. Synthesize them into one cohesive, actionable answer
  3. Resolve contradictions between Beta's analyses
  4. Send the final RESPONSE_FINAL back toward the original requester
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


import asyncio
import logging
import time
from typing import Dict, Optional

from config.hive_config import ROUTER_HOST, ROUTER_PORT, PacketType
from core.packet import Packet
from nodes.base_node import BaseNode

log = logging.getLogger(__name__)

# Allow some time for late-arriving partial results
SYNTHESIS_DEBOUNCE_S: float = 0.5


class GammaNode(BaseNode):
    """
    Synthesis & aggregation agent.

    Receives consolidated analyses from Alpha and produces the
    final answer that goes back to the original requester.
    """

    def __init__(
        self,
        router_host: str = ROUTER_HOST,
        router_port: int = ROUTER_PORT,
    ) -> None:
        super().__init__("gamma", router_host, router_port)

        # Track in-progress synthesis tasks to avoid duplicates
        self._in_progress: Dict[str, asyncio.Task] = {}
        self._completed_responses: Dict[str, str] = {}  # msg_id → final text

    # ── Query Handler ─────────────────────────────────────────────────────────

    async def handle_query(self, packet: Packet) -> Optional[str]:
        """
        Receive consolidated analyses from Alpha.
        Synthesize and emit RESPONSE_FINAL.
        """
        body = packet.payload.body
        combined_analyses = body.get("text", "")
        original_query = body.get("original_query", "")
        original_msg_id = body.get("original_msg_id", packet.payload.msg_id)
        sub_count = body.get("sub_response_count", 1)

        # Guard against duplicate synthesis (network retry scenarios)
        if original_msg_id in self._completed_responses:
            log.info("[gamma] Already synthesized msg_id=%s — skipping", original_msg_id[:8])
            return None

        log.info(
            "[gamma] Synthesizing %d sub-analyses for: %s...",
            sub_count, original_query[:80],
        )

        t0 = time.monotonic()
        final_answer = await self._synthesize(original_query, combined_analyses)
        elapsed = (time.monotonic() - t0) * 1000

        log.info(
            "[gamma] Synthesis complete: %d chars in %.0fms",
            len(final_answer), elapsed,
        )

        self._completed_responses[original_msg_id] = final_answer

        # Send RESPONSE_FINAL back to alpha (who will forward to original client)
        # In this architecture alpha is the entry-point, so we send to alpha.
        # A more sophisticated implementation would track the original client address.
        final_packet = Packet.build(
            PacketType.RESPONSE_FINAL,
            src=self.node_id,
            dst="alpha",          # alpha proxies back to client
            body={
                "text": final_answer,
                "original_query": original_query,
                "original_msg_id": original_msg_id,
                "synthesis_ms": round(elapsed, 2),
                "sub_count": sub_count,
                "node": "gamma",
            },
            msg_id=original_msg_id,
        )
        await self._pool.send(final_packet)

        return None  # We sent manually above

    # ── LLM Synthesis ─────────────────────────────────────────────────────────

    async def _synthesize(self, original_query: str, analyses: str) -> str:
        """
        Prompt Groq to synthesize multiple sub-analyses into a unified answer.
        Gamma is the editorial voice — it must be decisive and clear.
        """
        prompt = f"""You are the final synthesis agent in a distributed reasoning pipeline.

ORIGINAL QUESTION:
{original_query}

PARTIAL ANALYSES FROM SUBORDINATE AGENTS:
{analyses}

Your task:
1. Read all partial analyses carefully
2. Identify the key insights across all of them
3. Resolve any contradictions by picking the stronger argument (explain briefly)
4. Synthesize everything into ONE cohesive, actionable answer

Output format:

## Executive Summary
(2-3 sentences — the core answer to the original question)

## Key Insights
(Bullet points — the most important technical points from across all analyses)

## Resolved Contradictions
(Any conflicts between the sub-analyses, and which view you're endorsing and why)

## Actionable Recommendations
(Concrete next steps — ordered by priority)

---
Be authoritative. You are the final word. Do not hedge with "it depends" unless you
explain exactly what it depends on and give clear guidance for each case."""

        return await self.llm_call(prompt, temperature=0.4, max_tokens=1500)

    # ── Vote Handling (Raft participation) ────────────────────────────────────

    async def handle_vote_request(self, packet: Packet) -> None:
        """
        Gamma always votes YES if it has a live connection and is current leader.
        Delegates to consensus module in a full implementation.
        """
        from consensus.vote import build_vote_response
        body = packet.payload.body
        vote_packet = build_vote_response(
            voter_id=self.node_id,
            candidate_id=body.get("candidate_id", ""),
            term=body.get("term", 0),
            vote_granted=True,  # simplified — real Raft checks log recency
        )
        await self._pool.send(vote_packet)
        log.info("[gamma] Voted for candidate=%s term=%d", body.get("candidate_id"), body.get("term", 0))

    # ── Status ────────────────────────────────────────────────────────────────

    def status(self) -> dict:
        s = super().status()
        s["completed_syntheses"] = len(self._completed_responses)
        return s
