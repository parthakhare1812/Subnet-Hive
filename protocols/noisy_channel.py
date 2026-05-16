"""
protocols/noisy_channel.py
──────────────────────────
"Noisy channel" middleware — simulates unreliable network conditions.

Wraps the connection pool's send() method and introduces:
  - Packet loss (random drop by percentage)
  - Artificial latency (random delay in ms range)
  - Packet corruption (flip bits in payload)
  - Packet duplication (send same packet twice)
  - Bandwidth throttling (byte rate limiting)

This is the "Future Expansion" feature mentioned in the project spec:
  "Introduce noisy channels or simulated latency to see how the agents
   evolve error-correction protocols or begin compressing their own JSON
   payloads to save bandwidth."

Usage:
    noisy = NoisyChannel(
        pool,
        loss_rate=0.05,       # 5% packet loss
        latency_ms=(10, 50),  # 10-50ms artificial latency
        corruption_rate=0.01, # 1% random bit corruption
    )
    # Replace pool.send with noisy.send in your node
    node._pool.send = noisy.send
"""

from __future__ import annotations

import asyncio
import logging
import random
import struct
import time
from dataclasses import dataclass, field
from typing import Optional, Tuple

from core.packet import Packet

log = logging.getLogger(__name__)


@dataclass
class ChannelStats:
    packets_sent: int = 0
    packets_dropped: int = 0
    packets_corrupted: int = 0
    packets_duplicated: int = 0
    total_delay_ms: float = 0.0
    bytes_throttled: int = 0


class NoisyChannel:
    """
    Drop-in wrapper around a ConnectionPool that injects configurable
    network impairments. Useful for testing agent resilience.

    All rates are floats in [0.0, 1.0].
    """

    def __init__(
        self,
        pool,
        loss_rate: float = 0.0,
        latency_ms: Tuple[float, float] = (0.0, 0.0),
        corruption_rate: float = 0.0,
        duplication_rate: float = 0.0,
        bandwidth_bps: Optional[int] = None,    # bytes per second; None = unlimited
        seed: Optional[int] = None,
    ) -> None:
        self._pool = pool
        self.loss_rate = loss_rate
        self.latency_ms = latency_ms
        self.corruption_rate = corruption_rate
        self.duplication_rate = duplication_rate
        self.bandwidth_bps = bandwidth_bps
        self._rng = random.Random(seed)
        self.stats = ChannelStats()
        self._send_lock = asyncio.Lock()
        self._bytes_sent_this_second: int = 0
        self._rate_window_start: float = time.monotonic()

    async def send(self, packet: Packet) -> None:
        """Send a packet through the noisy channel."""
        self.stats.packets_sent += 1

        # ── 1. Random Packet Loss ─────────────────────────────────────────────
        if self._rng.random() < self.loss_rate:
            self.stats.packets_dropped += 1
            log.debug(
                "[noisy] DROPPED %s → %s [%s]",
                packet.payload.src, packet.payload.dst, packet.type_name(),
            )
            return

        # ── 2. Artificial Latency ─────────────────────────────────────────────
        min_ms, max_ms = self.latency_ms
        if max_ms > 0:
            delay_s = self._rng.uniform(min_ms, max_ms) / 1000
            self.stats.total_delay_ms += delay_s * 1000
            await asyncio.sleep(delay_s)

        # ── 3. Payload Corruption ─────────────────────────────────────────────
        if self._rng.random() < self.corruption_rate:
            packet = self._corrupt_packet(packet)
            self.stats.packets_corrupted += 1
            log.warning(
                "[noisy] CORRUPTED %s → %s [%s]",
                packet.payload.src, packet.payload.dst, packet.type_name(),
            )

        # ── 4. Bandwidth Throttling ───────────────────────────────────────────
        if self.bandwidth_bps:
            await self._throttle(len(packet.to_bytes()))

        # ── 5. Send (possibly duplicated) ─────────────────────────────────────
        await self._pool.send(packet)

        if self._rng.random() < self.duplication_rate:
            self.stats.packets_duplicated += 1
            log.debug(
                "[noisy] DUPLICATED %s → %s [%s]",
                packet.payload.src, packet.payload.dst, packet.type_name(),
            )
            await asyncio.sleep(0.001)  # tiny gap before duplicate
            await self._pool.send(packet)

    # ── Helpers ───────────────────────────────────────────────────────────────

    def _corrupt_packet(self, packet: Packet) -> Packet:
        """
        Flip a random bit in the packet body text (if present).
        This simulates electromagnetic interference or memory errors.
        """
        try:
            body = packet.payload.body
            if isinstance(body, dict) and "text" in body and body["text"]:
                text = body["text"]
                idx = self._rng.randint(0, len(text) - 1)
                char = chr(ord(text[idx]) ^ 0x01)   # flip one bit
                body["text"] = text[:idx] + char + text[idx+1:]
                # Rebuild packet with corrupted body
                return Packet.build(
                    packet.packet_type,
                    src=packet.payload.src,
                    dst=packet.payload.dst,
                    body=body,
                    msg_id=packet.payload.msg_id,
                )
        except Exception:
            pass
        return packet

    async def _throttle(self, byte_count: int) -> None:
        """Token bucket rate limiter."""
        async with self._send_lock:
            now = time.monotonic()
            elapsed = now - self._rate_window_start

            if elapsed >= 1.0:
                self._bytes_sent_this_second = 0
                self._rate_window_start = now

            self._bytes_sent_this_second += byte_count
            self.stats.bytes_throttled += byte_count

            if self._bytes_sent_this_second > self.bandwidth_bps:
                wait = 1.0 - elapsed
                if wait > 0:
                    await asyncio.sleep(wait)

    def report(self) -> dict:
        s = self.stats
        drop_pct = (s.packets_dropped / max(s.packets_sent, 1)) * 100
        return {
            "sent":       s.packets_sent,
            "dropped":    s.packets_dropped,
            "drop_pct":   f"{drop_pct:.1f}%",
            "corrupted":  s.packets_corrupted,
            "duplicated": s.packets_duplicated,
            "avg_delay_ms": (
                round(s.total_delay_ms / max(s.packets_sent, 1), 2)
            ),
        }
