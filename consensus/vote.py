"""
consensus/vote.py
─────────────────
Vote packet construction helpers for the Raft consensus layer.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


import time

from config.hive_config import PacketType
from core.packet import Packet


def build_vote_response(
    voter_id: str,
    candidate_id: str,
    term: int,
    vote_granted: bool,
) -> Packet:
    """
    Construct a VOTE_RESPONSE packet.

    Args:
        voter_id:    The node casting the vote.
        candidate_id: The node being voted for.
        term:        The election term.
        vote_granted: Whether the vote is granted.
    """
    return Packet.build(
        PacketType.VOTE_RESPONSE,
        src=voter_id,
        dst=candidate_id,
        body={
            "voter_id": voter_id,
            "candidate_id": candidate_id,
            "term": term,
            "vote_granted": vote_granted,
            "timestamp": time.time(),
        },
    )


def build_leader_announcement(
    leader_id: str,
    term: int,
    dst: str = "*",
) -> Packet:
    """Construct a LEADER_ANNOUNCE broadcast packet."""
    return Packet.build(
        PacketType.LEADER_ANNOUNCE,
        src=leader_id,
        dst=dst,
        body={
            "leader_id": leader_id,
            "term": term,
            "timestamp": time.time(),
        },
    )
