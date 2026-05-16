"""
dashboard/terminal_ui.py
─────────────────────────
Matrix-style terminal dashboard for the Subnet Hive.

Displays in real-time:
  ┌─────────────────────────────────────────────────────────┐
  │  THE SUBNET HIVE — DISTRIBUTED SOCKET INTELLIGENCE      │
  │                                                         │
  │  NODE STATUS     │  ROUTER METRICS    │  LIVE PACKETS   │
  │  ─────────────   │  ──────────────    │  ────────────   │
  │  alpha  ● LIVE   │  Routed: 142       │  [QUERY] α→β    │
  │  beta   ● LIVE   │  Dropped: 2        │  [RESP]  β→α    │
  │  gamma  ● LIVE   │  Latency: 1.2ms    │  [FINAL] γ→α    │
  │                  │  Bytes: 48KB       │                  │
  └─────────────────────────────────────────────────────────┘

Run standalone:
    python dashboard/terminal_ui.py

Or import and embed in another script:
    from dashboard.terminal_ui import HiveDashboard
"""

from __future__ import annotations

import asyncio
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from collections import deque
from typing import Deque, Dict, List, Optional

import aiohttp
from rich import box
from rich.align import Align
from rich.columns import Columns
from rich.console import Console
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from config.hive_config import (
    DASHBOARD_HTTP_PORT,
    DASHBOARD_REFRESH_RATE_HZ,
    MAX_LOG_LINES,
    NODE_REGISTRY,
    ROUTER_HOST,
)

console = Console()

# Packet type color coding
PACKET_COLORS: Dict[str, str] = {
    "HANDSHAKE":       "cyan",
    "HANDSHAKE_ACK":   "bright_cyan",
    "HEARTBEAT":       "dim white",
    "HEARTBEAT_ACK":   "dim white",
    "QUERY":           "bright_yellow",
    "QUERY_FRAGMENT":  "yellow",
    "RESPONSE":        "bright_green",
    "RESPONSE_FINAL":  "bold bright_green",
    "VOTE_REQUEST":    "bright_magenta",
    "VOTE_RESPONSE":   "magenta",
    "LEADER_ANNOUNCE": "bold magenta",
    "ERROR":           "bold red",
}

NODE_STATUS_SYMBOLS: Dict[bool, str] = {
    True:  "● LIVE",
    False: "○ DEAD",
}

NODE_STATUS_COLORS: Dict[bool, str] = {
    True:  "bright_green",
    False: "bright_red",
}


class HiveDashboard:
    """
    Rich terminal UI that polls the HTTP monitor endpoint for metrics
    and renders an auto-updating matrix display.
    """

    def __init__(
        self,
        monitor_url: str = f"http://{ROUTER_HOST}:{DASHBOARD_HTTP_PORT}",
        refresh_hz: float = DASHBOARD_REFRESH_RATE_HZ,
    ) -> None:
        self.monitor_url = monitor_url
        self.refresh_interval = 1.0 / refresh_hz

        self._packet_log: Deque[dict] = deque(maxlen=MAX_LOG_LINES)
        self._router_metrics: Dict = {}
        self._node_statuses: Dict[str, bool] = {n: False for n in NODE_REGISTRY}
        self._start_time = time.time()
        self._session: Optional[aiohttp.ClientSession] = None

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    async def run(self) -> None:
        """Start the dashboard. Blocks until interrupted."""
        async with aiohttp.ClientSession() as session:
            self._session = session
            poll_task = asyncio.create_task(self._poll_loop())

            with Live(
                self._render(),
                console=console,
                refresh_per_second=DASHBOARD_REFRESH_RATE_HZ,
                screen=True,
            ) as live:
                try:
                    while True:
                        live.update(self._render())
                        await asyncio.sleep(self.refresh_interval)
                except (KeyboardInterrupt, asyncio.CancelledError):
                    poll_task.cancel()

    # ── Data Polling ──────────────────────────────────────────────────────────

    async def _poll_loop(self) -> None:
        while True:
            try:
                await self._fetch_metrics()
            except Exception:
                pass
            await asyncio.sleep(0.5)

    async def _fetch_metrics(self) -> None:
        assert self._session
        try:
            async with self._session.get(
                f"{self.monitor_url}/metrics", timeout=aiohttp.ClientTimeout(total=1.0)
            ) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    self._router_metrics = data.get("router", {})
                    nodes_alive = data.get("nodes_alive", [])
                    for name in self._node_statuses:
                        self._node_statuses[name] = name in nodes_alive
                    for entry in data.get("recent_events", []):
                        self._packet_log.appendleft(entry)
        except aiohttp.ClientConnectorError:
            pass  # Monitor not up yet

    # ── Rendering ─────────────────────────────────────────────────────────────

    def _render(self):
        uptime = time.time() - self._start_time

        # ── Title ─────────────────────────────────────────────────────────────
        title_text = Text()
        title_text.append("◈ ", style="bright_cyan")
        title_text.append("THE SUBNET HIVE", style="bold bright_white")
        title_text.append(" — DISTRIBUTED SOCKET INTELLIGENCE", style="dim white")
        title_text.append(
            f"   uptime: {_fmt_duration(uptime)}",
            style="dim cyan",
        )

        # ── Node Status Panel ─────────────────────────────────────────────────
        node_table = Table(box=box.SIMPLE, show_header=False, padding=(0, 1))
        node_table.add_column("node", style="dim white", no_wrap=True)
        node_table.add_column("status", no_wrap=True)
        node_table.add_column("port", style="dim cyan", no_wrap=True)

        for name, (host, port) in NODE_REGISTRY.items():
            alive = self._node_statuses.get(name, False)
            status_str = NODE_STATUS_SYMBOLS[alive]
            status_style = NODE_STATUS_COLORS[alive]
            node_table.add_row(
                f"[bold]{name.upper()}[/bold]",
                f"[{status_style}]{status_str}[/{status_style}]",
                f":{port}",
            )

        node_panel = Panel(
            node_table,
            title="[bold cyan]NODE MESH[/bold cyan]",
            border_style="cyan",
            padding=(0, 1),
        )

        # ── Router Metrics Panel ───────────────────────────────────────────────
        m = self._router_metrics
        metrics_table = Table(box=box.SIMPLE, show_header=False, padding=(0, 1))
        metrics_table.add_column("key", style="dim white")
        metrics_table.add_column("val", style="bright_white")

        metrics_table.add_row(
            "Routed",
            f"[bright_green]{m.get('packets_routed', 0):,}[/bright_green]",
        )
        metrics_table.add_row(
            "Dropped",
            f"[bright_red]{m.get('packets_dropped', 0):,}[/bright_red]",
        )
        metrics_table.add_row(
            "Avg Latency",
            f"[yellow]{m.get('avg_latency_ms', 0):.2f}ms[/yellow]",
        )
        metrics_table.add_row(
            "Bytes Fwd",
            f"[cyan]{_fmt_bytes(m.get('bytes_forwarded', 0))}[/cyan]",
        )
        metrics_table.add_row(
            "Errors",
            f"[red]{m.get('errors', 0)}[/red]",
        )

        router_panel = Panel(
            metrics_table,
            title="[bold yellow]ROUTER[/bold yellow]",
            border_style="yellow",
            padding=(0, 1),
        )

        # ── Live Packet Log Panel ─────────────────────────────────────────────
        log_text = Text()
        seen = set()
        shown = 0
        for entry in list(self._packet_log)[:30]:
            key = str(entry)
            if key in seen:
                continue
            seen.add(key)
            if isinstance(entry, str):
                log_text.append(_format_log_line(entry) + "\n")
            shown += 1

        log_panel = Panel(
            log_text,
            title="[bold magenta]PACKET STREAM[/bold magenta]",
            border_style="magenta",
            padding=(0, 1),
        )

        # ── Assemble Layout ───────────────────────────────────────────────────
        columns = Columns(
            [node_panel, router_panel, log_panel],
            equal=False,
            expand=True,
        )

        return Panel(
            columns,
            title=title_text,
            border_style="bright_blue",
            subtitle="[dim]Ctrl+C to exit[/dim]",
        )


# ─── Helpers ──────────────────────────────────────────────────────────────────

def _format_log_line(line: str) -> Text:
    """Color-code a log line based on packet type keywords."""
    text = Text(no_wrap=True, overflow="ellipsis")
    color = "white"
    for keyword, c in PACKET_COLORS.items():
        if keyword in line:
            color = c
            break
    text.append(line, style=color)
    return text


def _fmt_bytes(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f}{unit}"
        n /= 1024
    return f"{n:.1f}TB"


def _fmt_duration(seconds: float) -> str:
    s = int(seconds)
    if s < 60:
        return f"{s}s"
    if s < 3600:
        return f"{s//60}m{s%60:02d}s"
    return f"{s//3600}h{(s%3600)//60:02d}m"


# ─── Entry Point ──────────────────────────────────────────────────────────────

async def _main():
    console.print(
        "[bold bright_cyan]Connecting to hive monitor...[/bold bright_cyan]"
    )
    dashboard = HiveDashboard()
    await dashboard.run()


if __name__ == "__main__":
    try:
        asyncio.run(_main())
    except KeyboardInterrupt:
        console.print("\n[dim]Dashboard closed.[/dim]")
