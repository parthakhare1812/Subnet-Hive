"""
scripts/launch_hive.py
───────────────────────
Hive orchestrator — launches all components in a single terminal.

Starts (in order):
  1. Router      (tcp://127.0.0.1:5000)
  2. HTTP Monitor (http://127.0.0.1:8080)
  3. Alpha Node  (tcp://127.0.0.1:5001 → router)
  4. Beta Node   (tcp://127.0.0.1:5002 → router)
  5. Gamma Node  (tcp://127.0.0.1:5003 → router)

Usage:
    export GROQ_API_KEY="gsk_..."
    python scripts/launch_hive.py

    # With verbose packet logging:
    python scripts/launch_hive.py --verbose

    # Skip dashboard (useful for CI/scripting):
    python scripts/launch_hive.py --no-dashboard
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
import time

# Allow imports from project root
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from rich.console import Console
from rich.panel import Panel

from config.hive_config import HiveConfig, NODE_REGISTRY, ROUTER_HOST, ROUTER_PORT
from core.router import HiveRouter
from dashboard.http_monitor import HiveMonitor
from nodes.alpha_node import AlphaNode
from nodes.beta_node import BetaNode
from nodes.gamma_node import GammaNode

console = Console()
log = logging.getLogger("launch_hive")


async def launch(verbose: bool = False, no_dashboard: bool = False) -> None:
    """Start all hive components and run until cancelled."""

    # ── Validate config ───────────────────────────────────────────────────────
    cfg = HiveConfig()
    try:
        cfg.validate()
    except EnvironmentError as exc:
        console.print(f"[bold red]Configuration error:[/bold red] {exc}")
        sys.exit(1)

    # ── Pretty banner ─────────────────────────────────────────────────────────
    console.print(
        Panel.fit(
            "[bold bright_cyan]THE SUBNET HIVE[/bold bright_cyan]\n"
            "[dim]Distributed Socket Intelligence[/dim]\n\n"
            f"[cyan]Router:[/cyan]   tcp://{ROUTER_HOST}:{ROUTER_PORT}\n"
            + "\n".join(
                f"[green]{name.capitalize()}:[/green]    tcp://{host}:{port}"
                for name, (host, port) in NODE_REGISTRY.items()
            )
            + "\n\n[dim]Press Ctrl+C to shutdown all nodes[/dim]",
            border_style="bright_blue",
            title="[bold]HIVE STARTUP[/bold]",
        )
    )

    # ── Create components ─────────────────────────────────────────────────────
    router = HiveRouter(ROUTER_HOST, ROUTER_PORT)
    monitor = HiveMonitor(router.metrics, router)
    alpha = AlphaNode(ROUTER_HOST, ROUTER_PORT)
    beta = BetaNode(ROUTER_HOST, ROUTER_PORT)
    gamma = GammaNode(ROUTER_HOST, ROUTER_PORT)

    # ── Launch ────────────────────────────────────────────────────────────────
    try:
        router_task   = asyncio.create_task(router.serve(),    name="router")
        monitor_task  = asyncio.create_task(monitor.serve(),   name="monitor")

        # Give router a moment to bind before nodes connect
        await asyncio.sleep(0.3)

        alpha_task    = asyncio.create_task(alpha.run(),       name="alpha")
        beta_task     = asyncio.create_task(beta.run(),        name="beta")
        gamma_task    = asyncio.create_task(gamma.run(),       name="gamma")

        console.print(
            "[bold bright_green]✓ All nodes launched.[/bold bright_green] "
            "[dim]Hive is alive.[/dim]"
        )
        console.print(
            f"[dim]HTTP monitor → http://{ROUTER_HOST}:8080/metrics[/dim]"
        )

        if not no_dashboard:
            console.print(
                "[dim]Run dashboard in another terminal: [/dim]"
                "[bold]python dashboard/terminal_ui.py[/bold]"
            )

        # Wait for all tasks (runs until KeyboardInterrupt)
        await asyncio.gather(
            router_task,
            monitor_task,
            alpha_task,
            beta_task,
            gamma_task,
            return_exceptions=True,
        )

    except (KeyboardInterrupt, asyncio.CancelledError):
        console.print("\n[bold yellow]Shutting down hive...[/bold yellow]")

    finally:
        await router.shutdown()
        await alpha.stop()
        await beta.stop()
        await gamma.stop()
        console.print("[bold]Hive offline.[/bold]")


def _configure_logging(verbose: bool) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(name)-12s] %(levelname)-8s %(message)s",
        datefmt="%H:%M:%S",
    )
    # Suppress noisy third-party loggers unless in verbose mode
    if not verbose:
        for lib in ("aiohttp", "asyncio", "groq", "httpx"):
            logging.getLogger(lib).setLevel(logging.WARNING)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Launch the Subnet Hive")
    parser.add_argument("--verbose", "-v", action="store_true", help="Debug logging")
    parser.add_argument("--no-dashboard", action="store_true", help="Skip dashboard hint")
    args = parser.parse_args()

    _configure_logging(args.verbose)

    try:
        asyncio.run(launch(verbose=args.verbose, no_dashboard=args.no_dashboard))
    except KeyboardInterrupt:
        pass
