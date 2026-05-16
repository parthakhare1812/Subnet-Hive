"""
tests/test_packet.py
────────────────────
Unit tests for core/packet.py

Run with: python -m pytest tests/test_packet.py -v
"""

from __future__ import annotations

import sys
import os
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.hive_config import PacketType
from core.packet import (
    MagicMismatchError,
    Packet,
    PacketTooLargeError,
    Payload,
    VersionMismatchError,
)


# ─── Payload Tests ─────────────────────────────────────────────────────────────

class TestPayload:
    def test_round_trip(self):
        p = Payload(src="alpha", dst="beta", body={"text": "hello"})
        d = p.to_dict()
        p2 = Payload.from_dict(d)
        assert p2.src == "alpha"
        assert p2.dst == "beta"
        assert p2.body == {"text": "hello"}
        assert p2.msg_id == p.msg_id

    def test_age_ms_positive(self):
        import time
        p = Payload(src="a", dst="b", body={})
        time.sleep(0.01)
        assert p.age_ms() >= 10


# ─── Packet Serialization Tests ────────────────────────────────────────────────

class TestPacketSerialization:
    def test_build_and_parse_roundtrip(self):
        original = Packet.build(
            PacketType.QUERY,
            src="alpha",
            dst="beta",
            body={"text": "How do we optimize a DHT?"},
        )
        raw = original.to_bytes()
        restored = Packet.from_bytes(raw)

        assert restored.packet_type == PacketType.QUERY
        assert restored.payload.src == "alpha"
        assert restored.payload.dst == "beta"
        assert restored.payload.body["text"] == "How do we optimize a DHT?"
        assert restored.payload.msg_id == original.payload.msg_id

    def test_magic_in_header(self):
        packet = Packet.build(PacketType.HEARTBEAT, src="a", dst="b", body={})
        raw = packet.to_bytes()
        assert raw[:4] == b"\xDE\xAD\xBE\xEF"

    def test_bad_magic_raises(self):
        packet = Packet.build(PacketType.QUERY, src="a", dst="b", body={"x": 1})
        raw = bytearray(packet.to_bytes())
        raw[0] = 0xFF  # corrupt magic
        with pytest.raises(MagicMismatchError):
            Packet.from_bytes(bytes(raw))

    def test_version_mismatch_raises(self):
        packet = Packet.build(PacketType.QUERY, src="a", dst="b", body={})
        raw = bytearray(packet.to_bytes())
        raw[4] = 99  # corrupt version byte
        with pytest.raises(VersionMismatchError):
            Packet.from_bytes(bytes(raw))

    def test_truncated_header_raises(self):
        from core.packet import PacketError
        with pytest.raises(PacketError):
            Packet.from_bytes(b"\xDE\xAD\xBE")  # incomplete header

    def test_large_body_compressed(self):
        """Bodies over COMPRESSION_THRESHOLD_BYTES should be compressed."""
        from config.hive_config import COMPRESSION_THRESHOLD_BYTES
        big_body = {"data": "x" * (COMPRESSION_THRESHOLD_BYTES + 100)}
        packet = Packet.build(PacketType.QUERY, src="a", dst="b", body=big_body)
        raw = packet.to_bytes()
        restored = Packet.from_bytes(raw)
        assert restored.payload.body["data"] == big_body["data"]

    def test_nested_body(self):
        body = {
            "text": "test",
            "meta": {"index": 1, "tags": ["raft", "consensus"]},
            "scores": [0.9, 0.8, 0.7],
        }
        packet = Packet.build(PacketType.RESPONSE, src="gamma", dst="alpha", body=body)
        restored = Packet.from_bytes(packet.to_bytes())
        assert restored.payload.body == body

    def test_type_name_lookup(self):
        packet = Packet.build(PacketType.VOTE_REQUEST, src="a", dst="b", body={})
        assert packet.type_name() == "VOTE_REQUEST"

    def test_header_hex_format(self):
        packet = Packet.build(PacketType.HANDSHAKE, src="a", dst="b", body={})
        hex_str = packet.header_hex()
        # Should be 10 bytes → "XX XX XX XX XX XX XX XX XX XX" (29 chars)
        parts = hex_str.split()
        assert len(parts) == 10

    def test_empty_body(self):
        packet = Packet.build(PacketType.HEARTBEAT_ACK, src="router", dst="alpha", body={})
        restored = Packet.from_bytes(packet.to_bytes())
        assert restored.payload.body == {}

    def test_unicode_body(self):
        body = {"text": "Héllo Wörld — 日本語 — 🚀"}
        packet = Packet.build(PacketType.QUERY, src="a", dst="b", body=body)
        restored = Packet.from_bytes(packet.to_bytes())
        assert restored.payload.body["text"] == body["text"]


# ─── Router Tests ─────────────────────────────────────────────────────────────

class TestRouter:
    """Integration-style tests that don't require actual sockets."""

    def test_router_metrics_initial(self):
        from core.router import RouterMetrics
        m = RouterMetrics()
        assert m.packets_routed == 0
        assert m.avg_latency_ms() == 0.0

    def test_router_metrics_record_event(self):
        from core.router import RouterMetrics
        m = RouterMetrics()
        m.record_event("Test event")
        assert "Test event" in m.event_log[0]


# ─── Consensus Tests ──────────────────────────────────────────────────────────

class TestRaft:
    def test_initial_state(self):
        from consensus.raft import RaftRole, RaftState
        state = RaftState("alpha", {"beta", "gamma"})
        assert state.role == RaftRole.FOLLOWER
        assert state.current_term == 0
        assert state.voted_for is None
        assert state.leader_id is None

    def test_become_candidate(self):
        from consensus.raft import RaftRole, RaftState
        state = RaftState("alpha", {"beta", "gamma"})
        state.become_candidate()
        assert state.role == RaftRole.CANDIDATE
        assert state.current_term == 1
        assert state.voted_for == "alpha"
        assert "alpha" in state.votes_received

    def test_become_leader(self):
        from consensus.raft import RaftRole, RaftState
        state = RaftState("alpha", {"beta", "gamma"})
        state.become_candidate()
        state.votes_received.add("beta")  # simulate receiving a vote
        assert state.has_quorum()
        state.become_leader()
        assert state.role == RaftRole.LEADER
        assert state.is_leader

    def test_higher_term_reverts_to_follower(self):
        from consensus.raft import RaftRole, RaftState
        state = RaftState("alpha", {"beta", "gamma"})
        state.become_candidate()  # term = 1
        state.become_follower(term=5, leader_id="gamma")
        assert state.role == RaftRole.FOLLOWER
        assert state.current_term == 5
        assert state.leader_id == "gamma"

    def test_vote_response_builder(self):
        from consensus.vote import build_vote_response
        packet = build_vote_response("alpha", "gamma", term=3, vote_granted=True)
        assert packet.payload.body["vote_granted"] is True
        assert packet.payload.body["term"] == 3
        assert packet.payload.src == "alpha"
        assert packet.payload.dst == "gamma"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
