"""
consensus/raft.py
─────────────────
Simplified Raft-inspired leader election for the Subnet Hive.

This implements the core Raft state machine:
  - Follower → Candidate → Leader
  - Leader sends periodic heartbeats
  - Followers that miss heartbeats start elections
  - Candidates request votes; winner becomes new Leader

Full Raft log replication is out of scope here — this focuses on
leader election which is sufficient for Gamma failover.

References:
  "In Search of an Understandable Consensus Algorithm" — Ongaro & Ousterhout (2014)
  https://raft.github.io/raft.pdf
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


import asyncio
import logging
import random
import time
from enum import Enum, auto
from typing import Dict, Optional, Set

from config.hive_config import (
    RAFT_ELECTION_TIMEOUT_RANGE_MS,
    RAFT_HEARTBEAT_INTERVAL_MS,
    RAFT_QUORUM_SIZE,
    PacketType,
)
from core.packet import Packet

log = logging.getLogger(__name__)


class RaftRole(Enum):
    FOLLOWER  = auto()
    CANDIDATE = auto()
    LEADER    = auto()


class RaftState:
    """
    Persistent Raft state for one node.

    In a real system, currentTerm, votedFor, and log are persisted to disk.
    Here we keep them in memory (acceptable for a demo network).
    """

    def __init__(self, node_id: str, all_node_ids: Set[str]) -> None:
        self.node_id = node_id
        self.all_node_ids = all_node_ids

        # Persistent state (survives restarts in real Raft)
        self.current_term: int = 0
        self.voted_for: Optional[str] = None

        # Volatile state
        self.role: RaftRole = RaftRole.FOLLOWER
        self.leader_id: Optional[str] = None
        self.votes_received: Set[str] = set()
        self.last_heartbeat: float = time.time()

    @property
    def is_leader(self) -> bool:
        return self.role == RaftRole.LEADER

    @property
    def is_candidate(self) -> bool:
        return self.role == RaftRole.CANDIDATE

    def has_quorum(self) -> bool:
        return len(self.votes_received) >= RAFT_QUORUM_SIZE

    def become_follower(self, term: int, leader_id: Optional[str] = None) -> None:
        log.info(
            "[raft/%s] → FOLLOWER (term=%d, leader=%s)",
            self.node_id, term, leader_id,
        )
        self.role = RaftRole.FOLLOWER
        self.current_term = term
        self.voted_for = None
        self.votes_received.clear()
        self.leader_id = leader_id
        self.last_heartbeat = time.time()

    def become_candidate(self) -> None:
        self.current_term += 1
        self.role = RaftRole.CANDIDATE
        self.voted_for = self.node_id
        self.votes_received = {self.node_id}
        self.leader_id = None
        log.info(
            "[raft/%s] → CANDIDATE (term=%d)",
            self.node_id, self.current_term,
        )

    def become_leader(self) -> None:
        self.role = RaftRole.LEADER
        self.leader_id = self.node_id
        log.info(
            "[raft/%s] → LEADER (term=%d) with %d votes",
            self.node_id, self.current_term, len(self.votes_received),
        )


class RaftEngine:
    """
    Raft election engine for a single node.

    Usage:
        engine = RaftEngine(node_id="gamma", peers={"alpha", "beta"}, send_fn=pool.send)
        asyncio.create_task(engine.run())
    """

    def __init__(
        self,
        node_id: str,
        peers: Set[str],
        send_fn,               # async callable: (Packet) → None
    ) -> None:
        self.state = RaftState(node_id, peers | {node_id})
        self._peers = peers
        self._send = send_fn
        self._running = False
        self._election_task: Optional[asyncio.Task] = None

    # ── Main Loop ─────────────────────────────────────────────────────────────

    async def run(self) -> None:
        """Run the Raft state machine until cancelled."""
        self._running = True
        log.info("[raft/%s] Engine started (peers=%s)", self.state.node_id, self._peers)

        while self._running:
            if self.state.role == RaftRole.LEADER:
                await self._leader_loop()
            else:
                await self._follower_loop()

    async def _follower_loop(self) -> None:
        """Wait for a heartbeat; start election if timeout fires."""
        timeout_ms = random.randint(*RAFT_ELECTION_TIMEOUT_RANGE_MS)
        timeout_s = timeout_ms / 1000

        try:
            await asyncio.wait_for(
                self._wait_for_heartbeat(),
                timeout=timeout_s,
            )
        except asyncio.TimeoutError:
            if self.state.role == RaftRole.FOLLOWER:
                log.info(
                    "[raft/%s] Election timeout after %dms — starting election",
                    self.state.node_id, timeout_ms,
                )
                await self._start_election()

    async def _wait_for_heartbeat(self) -> None:
        """Block until a heartbeat is received (signals via last_heartbeat update)."""
        prev = self.state.last_heartbeat
        while self.state.last_heartbeat == prev:
            await asyncio.sleep(0.01)

    async def _leader_loop(self) -> None:
        """Send heartbeats to all peers."""
        hb_interval = RAFT_HEARTBEAT_INTERVAL_MS / 1000
        await self._broadcast_heartbeat()
        await asyncio.sleep(hb_interval)

    # ── Elections ─────────────────────────────────────────────────────────────

    async def _start_election(self) -> None:
        self.state.become_candidate()
        await self._request_votes()

        # Give time for vote responses to arrive
        await asyncio.sleep(0.15)

        if self.state.is_candidate and self.state.has_quorum():
            self.state.become_leader()
            await self._announce_leadership()
        elif self.state.is_candidate:
            log.info(
                "[raft/%s] Election failed (got %d/%d votes) — reverting to follower",
                self.state.node_id,
                len(self.state.votes_received),
                RAFT_QUORUM_SIZE,
            )
            self.state.become_follower(self.state.current_term)

    async def _request_votes(self) -> None:
        """Broadcast VOTE_REQUEST to all peers."""
        for peer in self._peers:
            packet = Packet.build(
                PacketType.VOTE_REQUEST,
                src=self.state.node_id,
                dst=peer,
                body={
                    "candidate_id": self.state.node_id,
                    "term": self.state.current_term,
                },
            )
            try:
                await self._send(packet)
            except Exception as exc:
                log.warning("[raft/%s] Failed to send vote request to %s: %s",
                           self.state.node_id, peer, exc)

    async def _announce_leadership(self) -> None:
        """Broadcast LEADER_ANNOUNCE to all peers."""
        for peer in self._peers:
            packet = Packet.build(
                PacketType.LEADER_ANNOUNCE,
                src=self.state.node_id,
                dst=peer,
                body={
                    "leader_id": self.state.node_id,
                    "term": self.state.current_term,
                },
            )
            try:
                await self._send(packet)
            except Exception as exc:
                log.warning("[raft/%s] Failed to announce leadership to %s: %s",
                           self.state.node_id, peer, exc)

    async def _broadcast_heartbeat(self) -> None:
        """Leader sends heartbeat to maintain authority."""
        for peer in self._peers:
            packet = Packet.build(
                PacketType.HEARTBEAT,
                src=self.state.node_id,
                dst=peer,
                body={
                    "leader_id": self.state.node_id,
                    "term": self.state.current_term,
                    "ts": time.time(),
                },
            )
            try:
                await self._send(packet)
            except Exception:
                pass  # Dead peers are fine; they'll time out

    # ── Incoming Packet Handlers ──────────────────────────────────────────────

    def on_vote_request(self, packet: Packet) -> bool:
        """
        Process an incoming VOTE_REQUEST.
        Returns True if this node grants the vote.
        """
        body = packet.payload.body
        candidate_id = body.get("candidate_id", "")
        candidate_term = body.get("term", 0)

        # Rule 1: If candidate's term < ours, reject
        if candidate_term < self.state.current_term:
            return False

        # Rule 2: If candidate's term > ours, update and reset
        if candidate_term > self.state.current_term:
            self.state.become_follower(candidate_term)

        # Rule 3: Vote for candidate if we haven't voted yet this term
        if self.state.voted_for in (None, candidate_id):
            self.state.voted_for = candidate_id
            self.state.last_heartbeat = time.time()
            log.info(
                "[raft/%s] Granted vote to %s (term=%d)",
                self.state.node_id, candidate_id, candidate_term,
            )
            return True

        return False

    def on_vote_response(self, packet: Packet) -> None:
        """Process an incoming VOTE_RESPONSE."""
        body = packet.payload.body
        if body.get("vote_granted") and self.state.is_candidate:
            voter = packet.payload.src
            self.state.votes_received.add(voter)
            log.info(
                "[raft/%s] Vote from %s. Total: %d/%d",
                self.state.node_id,
                voter,
                len(self.state.votes_received),
                RAFT_QUORUM_SIZE,
            )

    def on_leader_announce(self, packet: Packet) -> None:
        """Accept a new leader."""
        body = packet.payload.body
        leader_id = body.get("leader_id", "")
        term = body.get("term", 0)

        if term >= self.state.current_term:
            self.state.become_follower(term, leader_id=leader_id)
            log.info(
                "[raft/%s] Accepted leader=%s (term=%d)",
                self.state.node_id, leader_id, term,
            )

    def on_heartbeat(self, packet: Packet) -> None:
        """Reset election timer on receiving a heartbeat."""
        body = packet.payload.body
        term = body.get("term", 0)
        leader_id = body.get("leader_id", packet.payload.src)

        if term >= self.state.current_term:
            self.state.last_heartbeat = time.time()
            if self.state.leader_id != leader_id:
                self.state.leader_id = leader_id

    def stop(self) -> None:
        self._running = False
