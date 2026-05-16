"""
scripts/send_query.py
──────────────────────
CLI tool to inject a query directly into the Subnet Hive.

Can be run in two ways:
  1. With a query argument:
       python scripts/send_query.py "How do we optimize a DHT?"

  2. With no argument — will prompt you to type interactively:
       python scripts/send_query.py

Architecture:
    Client (this script)
        → QUERY → Router → Alpha
                             ↓ (decompose)
                          Beta (elaborate sub-problems)
                             ↓
                          Gamma (synthesize)
                             ↓
    Client ← RESPONSE_FINAL ← Router ← Alpha (proxy back)
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
import time
import uuid

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from rich.console import Console
from rich.markdown import Markdown
from rich.panel import Panel
from rich.progress import Progress, SpinnerColumn, TextColumn, TimeElapsedColumn
from rich.prompt import Prompt

from config.hive_config import ROUTER_HOST, ROUTER_PORT, PacketType
from core.packet import Packet, read_packet, write_packet
from core.protocol import Connection, ConnectionState, perform_client_handshake

console = Console()

DEFAULT_TIMEOUT_S = 120


async def send_query(
    query: str,
    timeout_s: float = DEFAULT_TIMEOUT_S,
    router_host: str = ROUTER_HOST,
    router_port: int = ROUTER_PORT,
) -> None:
    """Connect to the router, send a query, and display the final answer."""

    client_id = f"client-{uuid.uuid4().hex[:6]}"
    msg_id = str(uuid.uuid4())

    console.print(
        Panel.fit(
            f"[bold bright_yellow]Query:[/bold bright_yellow] {query}\n"
            f"[dim]client_id={client_id}  msg_id={msg_id[:8]}...[/dim]",
            border_style="yellow",
        )
    )

    # ── Connect ───────────────────────────────────────────────────────────────
    try:
        reader, writer = await asyncio.open_connection(router_host, router_port)
    except ConnectionRefusedError:
        console.print(
            "[bold red]Error:[/bold red] Cannot connect to router at "
            f"{router_host}:{router_port}.\n"
            "Make sure the hive is running first:\n"
            "  [bold]python scripts/launch_hive.py[/bold]"
        )
        sys.exit(1)
    except OSError as e:
        console.print(f"[bold red]Connection error:[/bold red] {e}")
        sys.exit(1)

    conn = Connection(reader, writer, local_node_id=client_id)
    success = await perform_client_handshake(conn)
    if not success:
        console.print("[bold red]Handshake with router failed.[/bold red]")
        writer.close()
        sys.exit(1)

    console.print(
        f"[dim green]Connected to router "
        f"(session={conn.session_id[:8]})[/dim green]"
    )

    # ── Send Query ────────────────────────────────────────────────────────────
    query_packet = Packet.build(
        PacketType.QUERY,
        src=client_id,
        dst="alpha",
        body={"text": query},
        msg_id=msg_id,
    )
    await write_packet(writer, query_packet)
    t_sent = time.monotonic()

    console.print(
        f"[dim]→ QUERY dispatched to alpha "
        f"({len(query_packet.to_bytes())} bytes)[/dim]"
    )

    # ── Wait for RESPONSE_FINAL ───────────────────────────────────────────────
    final_answer: str | None = None

    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        TimeElapsedColumn(),
        console=console,
        transient=True,
    ) as progress:
        task = progress.add_task(
            "[cyan]Alpha decomposing → Beta elaborating → Gamma synthesizing...",
            total=None,
        )

        deadline = time.monotonic() + timeout_s

        while time.monotonic() < deadline:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break

            try:
                packet = await asyncio.wait_for(
                    read_packet(reader),
                    timeout=min(2.0, remaining),
                )
            except asyncio.TimeoutError:
                continue
            except asyncio.IncompleteReadError:
                console.print(
                    "[bold red]Router closed the connection unexpectedly.[/bold red]"
                )
                break

            # Ignore heartbeat noise
            if packet.packet_type in (
                PacketType.HEARTBEAT,
                PacketType.HEARTBEAT_ACK,
            ):
                continue

            # Got the final synthesized answer
            if packet.packet_type == PacketType.RESPONSE_FINAL:
                body = packet.payload.body
                if body.get("original_msg_id") == msg_id or body.get("msg_id") == msg_id:
                    final_answer = body.get("text", "")
                    break
                continue

            # Intermediate packets — update spinner label
            progress.update(
                task,
                description=(
                    f"[cyan]{packet.type_name()} "
                    f"{packet.payload.src} → {packet.payload.dst}..."
                ),
            )

    elapsed_ms = (time.monotonic() - t_sent) * 1000

    # ── Display Result ────────────────────────────────────────────────────────
    if final_answer is None:
        console.print(
            f"\n[bold red]Timeout after {timeout_s}s[/bold red] — "
            "no final response received.\n"
            "[dim]Check that all three nodes (alpha, beta, gamma) connected "
            "in the hive terminal.[/dim]"
        )
    else:
        console.print(
            Panel(
                Markdown(final_answer),
                title=(
                    f"[bold bright_green]GAMMA SYNTHESIS[/bold bright_green]  "
                    f"[dim]{elapsed_ms:.0f}ms[/dim]"
                ),
                border_style="bright_green",
                padding=(1, 2),
            )
        )

    # ── Cleanup ───────────────────────────────────────────────────────────────
    writer.close()
    try:
        await writer.wait_closed()
    except Exception:
        pass


def get_query_interactive() -> str:
    """Prompt the user to type a query when none was passed as an argument."""
    console.print(
        Panel.fit(
            "[bold bright_cyan]THE SUBNET HIVE[/bold bright_cyan] — Query Console\n"
            "[dim]Type your question below and press Enter.[/dim]",
            border_style="bright_blue",
        )
    )
    query = Prompt.ask("[bold yellow]Your query[/bold yellow]").strip()
    if not query:
        console.print("[bold red]No query entered. Exiting.[/bold red]")
        sys.exit(1)
    return query


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description=(
            "Send a query to the Subnet Hive and receive a synthesized answer.\n"
            "If no query is provided, you will be prompted to enter one interactively."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Examples:\n"
            '  python scripts/send_query.py "How do we optimize a DHT?"\n'
            "  python scripts/send_query.py  (interactive prompt)\n"
            '  python scripts/send_query.py --timeout 90 "Design a message queue"'
        ),
    )
    parser.add_argument(
        "query",
        type=str,
        nargs="?",           # makes the positional argument optional
        default=None,
        help="The question to ask the hive (omit to be prompted interactively)",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT_S,
        help=f"Seconds to wait for response (default: {DEFAULT_TIMEOUT_S})",
    )
    parser.add_argument(
        "--router-host",
        default=ROUTER_HOST,
        help=f"Router host (default: {ROUTER_HOST})",
    )
    parser.add_argument(
        "--router-port",
        type=int,
        default=ROUTER_PORT,
        help=f"Router port (default: {ROUTER_PORT})",
    )

    args = parser.parse_args()

    # If no query passed on the command line, ask interactively
    query_text = args.query if args.query else get_query_interactive()

    asyncio.run(
        send_query(
            query=query_text,
            timeout_s=args.timeout,
            router_host=args.router_host,
            router_port=args.router_port,
        )
    )