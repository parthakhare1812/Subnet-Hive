"""
nodes/beta_node.py
──────────────────
Beta Node — The Critic & Elaborator.

Beta receives individual sub-problems forwarded by Alpha and provides
deep analysis, trade-offs, and concrete recommendations for each.
It always includes its reasoning process and at least one concrete
counter-argument before settling on a recommendation.

Beta is stateless — every query is fully self-contained.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


import logging
from typing import Optional

from config.hive_config import ROUTER_HOST, ROUTER_PORT
from core.packet import Packet
from nodes.base_node import BaseNode

log = logging.getLogger(__name__)


class BetaNode(BaseNode):
    """
    Critique & elaboration agent.

    Receives sub-problems from Alpha, elaborates them with structured
    analysis, and replies directly to Alpha.
    """

    def __init__(
        self,
        router_host: str = ROUTER_HOST,
        router_port: int = ROUTER_PORT,
    ) -> None:
        super().__init__("beta", router_host, router_port)

    # ── Query Handler ─────────────────────────────────────────────────────────

    async def handle_query(self, packet: Packet) -> Optional[str]:
        """
        Elaborate on a sub-problem from Alpha.
        Returns the analysis text (auto-sent as RESPONSE by BaseNode).
        """
        body = packet.payload.body
        sub_problem = body.get("text", "")
        index = body.get("index", 0)
        total = body.get("total", 1)
        original_query = body.get("original_query", "")

        log.info(
            "[beta] Elaborating sub-problem %d/%d: %s...",
            index + 1, total, sub_problem[:80],
        )

        analysis = await self._elaborate(sub_problem, original_query, index + 1)

        log.info(
            "[beta] Analysis complete (%d chars) for sub-problem %d/%d",
            len(analysis), index + 1, total,
        )

        # Inject original_msg_id so Alpha's accumulator can correlate
        # BaseNode._handle_query_safe will send this as a RESPONSE packet.
        # We mutate packet body here so the response body carries it through.
        packet.payload.body["original_msg_id"] = body.get("original_msg_id")

        return analysis

    async def handle_response(self, packet: Packet) -> None:
        """Beta doesn't expect to receive RESPONSE packets. Log and ignore."""
        log.debug("[beta] Unexpected RESPONSE from %s — ignoring", packet.payload.src)

    # ── LLM Elaboration ───────────────────────────────────────────────────────

    async def _elaborate(
        self,
        sub_problem: str,
        original_query: str,
        index: int,
    ) -> str:
        """
        Deep elaboration prompt with structured output.
        Beta is instructed to include:
          1. Problem restatement
          2. Key technical considerations
          3. Trade-offs and counter-arguments
          4. Concrete recommendation with justification
        """
        prompt = f"""You are analyzing sub-problem {index} within a larger question.

LARGER QUESTION:
{original_query}

SUB-PROBLEM TO ANALYZE:
{sub_problem}

Provide a rigorous analysis in this exact structure:

## Problem Statement
(Restate the sub-problem precisely in your own words)

## Technical Considerations
(2-3 key technical factors — be specific, cite data structures, algorithms, or systems where relevant)

## Trade-offs & Counter-arguments
(What are the strongest arguments AGAINST the obvious solution? What does it sacrifice?)

## Recommendation
(One concrete recommendation with clear justification — no hedging)

Be terse and precise. Avoid filler sentences. Assume a senior engineer audience."""

        return await self.llm_call(prompt, temperature=0.5)
