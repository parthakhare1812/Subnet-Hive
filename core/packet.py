"""
core/packet.py
──────────────
Custom binary packet format for inter-node communication.

Wire format (big-endian):
  ┌──────────────┬──────────┬────────────┬──────────┬──────────────────────┐
  │  MAGIC (4B)  │ VER (1B) │  TYPE (1B) │ LEN (4B) │  PAYLOAD (variable)  │
  └──────────────┴──────────┴────────────┴──────────┴──────────────────────┘

- MAGIC   : 0xDEADBEEF — frame boundary / corruption detection
- VER     : Protocol version (currently 1)
- TYPE    : PacketType enum byte
- LEN     : uint32 — length of payload in bytes
- PAYLOAD : msgpack-encoded dict, optionally lz4/zlib compressed

The payload dict always contains:
  {
    "src":       str,    # sender node name
    "dst":       str,    # destination node name ("*" = broadcast)
    "msg_id":    str,    # UUID4 for request tracking
    "timestamp": float,  # unix epoch (seconds)
    "compressed": bool,  # whether payload body is compressed
    "body":      any,    # actual message content
  }
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


import hashlib
import lz4.frame
import msgpack
import struct
import time
import uuid
import zlib
from dataclasses import dataclass, field
from typing import Any, Dict, Optional

from config.hive_config import (
    COMPRESSION_ALGORITHM,
    COMPRESSION_THRESHOLD_BYTES,
    HEADER_SIZE,
    MAX_PACKET_SIZE,
    PACKET_MAGIC,
    PROTOCOL_VERSION,
    PacketType,
)


# ─── Exceptions ───────────────────────────────────────────────────────────────

class PacketError(Exception):
    """Raised on malformed or corrupt packets."""

class PacketTooLargeError(PacketError):
    """Raised when a packet exceeds MAX_PACKET_SIZE."""

class MagicMismatchError(PacketError):
    """Raised when the magic bytes don't match (corruption / framing error)."""

class VersionMismatchError(PacketError):
    """Raised when the protocol version is unsupported."""


# ─── Payload ─────────────────────────────────────────────────────────────────

@dataclass
class Payload:
    """Strongly-typed representation of a packet's logical payload."""

    src: str
    dst: str
    body: Any
    msg_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    timestamp: float = field(default_factory=time.time)
    compressed: bool = False
    checksum: Optional[str] = None          # sha256 of raw body bytes

    def to_dict(self) -> Dict[str, Any]:
        return {
            "src": self.src,
            "dst": self.dst,
            "msg_id": self.msg_id,
            "timestamp": self.timestamp,
            "compressed": self.compressed,
            "checksum": self.checksum,
            "body": self.body,
        }

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "Payload":
        return cls(
            src=d["src"],
            dst=d["dst"],
            body=d["body"],
            msg_id=d.get("msg_id", str(uuid.uuid4())),
            timestamp=d.get("timestamp", time.time()),
            compressed=d.get("compressed", False),
            checksum=d.get("checksum"),
        )

    def age_ms(self) -> float:
        """Milliseconds since this payload was created."""
        return (time.time() - self.timestamp) * 1000


# ─── Packet ───────────────────────────────────────────────────────────────────

@dataclass
class Packet:
    """
    A fully-formed wire packet.

    Creating:   Packet.build(packet_type, payload)
    Serializing: packet.to_bytes()
    Parsing:    Packet.from_bytes(raw_bytes)
    """

    packet_type: int
    payload: Payload
    version: int = PROTOCOL_VERSION

    # ── Construction ─────────────────────────────────────────────────────────

    @classmethod
    def build(
        cls,
        packet_type: int,
        src: str,
        dst: str,
        body: Any,
        msg_id: Optional[str] = None,
    ) -> "Packet":
        payload = Payload(
            src=src,
            dst=dst,
            body=body,
            msg_id=msg_id or str(uuid.uuid4()),
        )
        return cls(packet_type=packet_type, payload=payload)

    # ── Serialization ─────────────────────────────────────────────────────────

    def to_bytes(self) -> bytes:
        """
        Serialize to wire format.
        Applies compression if payload body exceeds threshold.
        """
        payload_dict = self.payload.to_dict()

        # Serialize body separately to check size / compute checksum
        raw_body = msgpack.packb(payload_dict["body"], use_bin_type=True)
        payload_dict["checksum"] = hashlib.sha256(raw_body).hexdigest()[:16]

        # Compress body if large enough
        if len(raw_body) >= COMPRESSION_THRESHOLD_BYTES:
            compressed_body = _compress(raw_body)
            payload_dict["compressed"] = True
            payload_dict["body"] = compressed_body      # bytes stored as body
        else:
            payload_dict["compressed"] = False

        # Pack full payload dict
        packed = msgpack.packb(payload_dict, use_bin_type=True)

        if len(packed) > MAX_PACKET_SIZE:
            raise PacketTooLargeError(
                f"Packet payload {len(packed)} bytes exceeds limit {MAX_PACKET_SIZE}"
            )

        # Build header: MAGIC(4) + VERSION(1) + TYPE(1) + LEN(4) = 10 bytes
        header = (
            PACKET_MAGIC
            + struct.pack("!B", self.version)
            + struct.pack("!B", self.packet_type)
            + struct.pack("!I", len(packed))
        )
        return header + packed

    # ── Deserialization ───────────────────────────────────────────────────────

    @classmethod
    def from_bytes(cls, raw: bytes) -> "Packet":
        """
        Parse a complete packet from raw bytes.
        Raises PacketError subclasses on malformed input.
        """
        if len(raw) < HEADER_SIZE:
            raise PacketError(
                f"Truncated packet: got {len(raw)} bytes, need at least {HEADER_SIZE}"
            )

        magic = raw[:4]
        if magic != PACKET_MAGIC:
            raise MagicMismatchError(
                f"Magic mismatch: expected {PACKET_MAGIC.hex()}, got {magic.hex()}"
            )

        version = struct.unpack("!B", raw[4:5])[0]
        if version != PROTOCOL_VERSION:
            raise VersionMismatchError(
                f"Protocol version {version} unsupported (expected {PROTOCOL_VERSION})"
            )

        packet_type = struct.unpack("!B", raw[5:6])[0]
        payload_len = struct.unpack("!I", raw[6:10])[0]

        if len(raw) < HEADER_SIZE + payload_len:
            raise PacketError(
                f"Incomplete packet: declared {payload_len} payload bytes, "
                f"got {len(raw) - HEADER_SIZE}"
            )

        packed_payload = raw[HEADER_SIZE : HEADER_SIZE + payload_len]
        payload_dict = msgpack.unpackb(packed_payload, raw=False)

        # Decompress body if needed
        if payload_dict.get("compressed"):
            compressed_body = payload_dict["body"]
            if isinstance(compressed_body, (bytes, bytearray)):
                raw_body = _decompress(bytes(compressed_body))
                payload_dict["body"] = msgpack.unpackb(raw_body, raw=False)
                payload_dict["compressed"] = False

        payload = Payload.from_dict(payload_dict)
        return cls(packet_type=packet_type, payload=payload, version=version)

    # ── Helpers ───────────────────────────────────────────────────────────────

    def header_hex(self) -> str:
        """Return a hex representation of just the header — useful for logging."""
        raw = self.to_bytes()
        return raw[:HEADER_SIZE].hex(sep=" ", bytes_per_sep=1).upper()

    def type_name(self) -> str:
        """Human-readable packet type name."""
        for name, val in vars(PacketType).items():
            if not name.startswith("_") and val == self.packet_type:
                return name
        return f"0x{self.packet_type:02X}"

    def __repr__(self) -> str:
        return (
            f"<Packet type={self.type_name()} "
            f"src={self.payload.src!r} dst={self.payload.dst!r} "
            f"msg_id={self.payload.msg_id[:8]}...>"
        )


# ─── Frame Reader ─────────────────────────────────────────────────────────────

async def read_packet(reader) -> Packet:
    """
    Read exactly one packet from an asyncio StreamReader.
    Handles partial reads transparently.
    """
    header = await reader.readexactly(HEADER_SIZE)
    magic = header[:4]
    if magic != PACKET_MAGIC:
        raise MagicMismatchError(f"Bad magic: {magic.hex()}")

    payload_len = struct.unpack("!I", header[6:10])[0]
    if payload_len > MAX_PACKET_SIZE:
        raise PacketTooLargeError(f"Declared payload {payload_len} > limit {MAX_PACKET_SIZE}")

    payload_bytes = await reader.readexactly(payload_len)
    return Packet.from_bytes(header + payload_bytes)


async def write_packet(writer, packet: Packet) -> None:
    """Write a packet to an asyncio StreamWriter and drain."""
    writer.write(packet.to_bytes())
    await writer.drain()


# ─── Compression Helpers ──────────────────────────────────────────────────────

def _compress(data: bytes) -> bytes:
    if COMPRESSION_ALGORITHM == "lz4":
        return lz4.frame.compress(data)
    return zlib.compress(data, level=6)


def _decompress(data: bytes) -> bytes:
    if COMPRESSION_ALGORITHM == "lz4":
        return lz4.frame.decompress(data)
    return zlib.decompress(data)
