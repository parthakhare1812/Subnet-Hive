"""
config/hive_config.py
─────────────────────
Central configuration for The Subnet Hive.
All tunable parameters live here — no magic numbers scattered through code.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Dict, Tuple


# ─── Network Topology ────────────────────────────────────────────────────────

ROUTER_HOST: str = "127.0.0.1"
ROUTER_PORT: int = 5000

NODE_REGISTRY: Dict[str, Tuple[str, int]] = {
    "alpha": ("127.0.0.1", 5001),
    "beta":  ("127.0.0.1", 5002),
    "gamma": ("127.0.0.1", 5003),
}

DASHBOARD_HOST: str = "127.0.0.1"
DASHBOARD_HTTP_PORT: int = 8080


# ─── Protocol Constants ───────────────────────────────────────────────────────

PACKET_MAGIC: bytes = b"\xDE\xAD\xBE\xEF"  # 4-byte magic for frame detection
PROTOCOL_VERSION: int = 1
MAX_PACKET_SIZE: int = 65_535               # bytes — hard cap on payload
HEADER_SIZE: int = 10                        # magic(4) + version(1) + type(1) + length(4)

# Packet Types
class PacketType:
    HANDSHAKE       = 0x01
    HANDSHAKE_ACK   = 0x02
    HEARTBEAT       = 0x03
    HEARTBEAT_ACK   = 0x04
    QUERY           = 0x10
    QUERY_FRAGMENT  = 0x11
    RESPONSE        = 0x20
    RESPONSE_FINAL  = 0x21
    VOTE_REQUEST    = 0x30
    VOTE_RESPONSE   = 0x31
    LEADER_ANNOUNCE = 0x32
    ERROR           = 0xFF


# ─── Timing & Reliability ─────────────────────────────────────────────────────

HEARTBEAT_INTERVAL_S: float = 2.0          # seconds between heartbeat pings
NODE_TIMEOUT_S: float = 8.0                # mark node dead after N seconds silence
RECONNECT_BACKOFF_S: float = 1.5           # base exponential backoff
MAX_RECONNECT_ATTEMPTS: int = 5
SOCKET_RECV_BUFSIZE: int = 4096            # bytes per recv() call


# ─── Compression ──────────────────────────────────────────────────────────────

COMPRESSION_THRESHOLD_BYTES: int = 512     # compress payloads larger than this
COMPRESSION_ALGORITHM: str = "lz4"         # "lz4" | "zlib"


# ─── AI / Groq ────────────────────────────────────────────────────────────────

GROQ_API_KEY: str = os.environ.get("GROQ_API_KEY", "")
GROQ_MODEL: str = "llama3-70b-8192"        # Fast, high-quality Groq model
GROQ_MAX_TOKENS: int = 1024
GROQ_TEMPERATURE: float = 0.7

NODE_SYSTEM_PROMPTS: Dict[str, str] = {
    "alpha": (
        "You are Alpha, a decomposition agent in a distributed AI mesh. "
        "Your sole job is to break complex problems into 2–4 clearly numbered "
        "sub-problems. Be precise and terse. Return ONLY the sub-problems as "
        "a numbered list. No preamble."
    ),
    "beta": (
        "You are Beta, a critique and elaboration agent in a distributed AI mesh. "
        "You receive a list of sub-problems and must expand each with analysis, "
        "trade-offs, and a concrete recommendation. Be rigorous. Return structured "
        "markdown with headers per sub-problem."
    ),
    "gamma": (
        "You are Gamma, the synthesis agent in a distributed AI mesh. "
        "You receive partial analyses from multiple agents and must synthesize them "
        "into one cohesive, actionable answer. Resolve any contradictions. "
        "Return a clean executive summary followed by key recommendations."
    ),
}


# ─── Raft Consensus ───────────────────────────────────────────────────────────

RAFT_ELECTION_TIMEOUT_RANGE_MS: Tuple[int, int] = (150, 300)
RAFT_HEARTBEAT_INTERVAL_MS: int = 50
RAFT_QUORUM_SIZE: int = 2                   # majority of 3 nodes


# ─── Logging ──────────────────────────────────────────────────────────────────

LOG_DIR: str = os.path.join(os.path.dirname(os.path.dirname(__file__)), "logs")
LOG_LEVEL: str = "DEBUG"
LOG_PACKET_HEXDUMP: bool = True             # log raw hex of each packet header


# ─── Dashboard ────────────────────────────────────────────────────────────────

DASHBOARD_REFRESH_RATE_HZ: float = 4.0     # terminal UI refresh rate
MAX_LOG_LINES: int = 200                    # circular buffer for terminal logs


@dataclass
class HiveConfig:
    """Runtime config object — instantiate once and pass around."""
    router_host: str = ROUTER_HOST
    router_port: int = ROUTER_PORT
    nodes: Dict[str, Tuple[str, int]] = field(default_factory=lambda: NODE_REGISTRY.copy())
    groq_api_key: str = field(default_factory=lambda: GROQ_API_KEY)
    groq_model: str = GROQ_MODEL
    compression_threshold: int = COMPRESSION_THRESHOLD_BYTES
    log_dir: str = LOG_DIR

    def node_address(self, name: str) -> Tuple[str, int]:
        if name not in self.nodes:
            raise KeyError(f"Unknown node: {name!r}. Known: {list(self.nodes)}")
        return self.nodes[name]

    def validate(self) -> None:
        if not self.groq_api_key:
            raise EnvironmentError(
                "GROQ_API_KEY is not set. Export it before launching the hive.\n"
                "  export GROQ_API_KEY='gsk_...'"
            )
        os.makedirs(self.log_dir, exist_ok=True)


# Singleton
_config: HiveConfig | None = None

def get_config() -> HiveConfig:
    global _config
    if _config is None:
        _config = HiveConfig()
    return _config
