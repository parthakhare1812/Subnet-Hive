# 🧠 The Subnet Hive — Distributed Socket Intelligence

> *A localized multi-agent system where lightweight AI nodes communicate entirely by passing custom packets over actual TCP/IP sockets.*

```
┌────────────────────────────────────────────────────────────────┐
│                     THE SUBNET HIVE                            │
│                                                                │
│   [NODE-A:5001] ──TCP──▶ [ROUTER:5000] ──TCP──▶ [NODE-B:5002] │
│         │                      │                      │        │
│         └──────────────────────┼──────────────────────┘        │
│                                ▼                               │
│                     [NODE-C:5003] (Aggregator)                 │
│                                │                               │
│                                ▼                               │
│                     [DASHBOARD:8080] (Monitor)                 │
└────────────────────────────────────────────────────────────────┘
```

## Architecture

The Subnet Hive is a **distributed AI reasoning mesh** — multiple independent AI nodes, each running on a local TCP port, that communicate by sending structured binary packets through a central router. No shared memory. No function calls across nodes. Only raw socket messages.

### Packet Anatomy

```
┌──────────────┬──────────┬────────────┬──────────┬──────────────────────┐
│  MAGIC (4B)  │ VER (1B) │  TYPE (1B) │ LEN (4B) │  PAYLOAD (variable)  │
└──────────────┴──────────┴────────────┴──────────┴──────────────────────┘
```

### Node Roles

| Node | Port | Role |
|------|------|------|
| Router | 5000 | Central packet switchboard, maintains routing table |
| Node-Alpha | 5001 | Primary reasoning agent (decomposition) |
| Node-Beta  | 5002 | Secondary agent (elaboration + critique) |
| Node-Gamma | 5003 | Aggregator agent (synthesis + consensus) |
| Dashboard  | 8080 | Terminal/HTTP monitor |

## Quickstart

```bash
# 1. Install dependencies
pip install -r requirements.txt

# 2. Set your Groq API key
export GROQ_API_KEY="your_key_here"

# 3. Launch the entire hive
python scripts/launch_hive.py

# 4. Send a query
python scripts/send_query.py "How do we optimize a distributed hash table?"

# 5. Watch the matrix dashboard
python dashboard/terminal_ui.py
```

## Project Structure

```
subnet_hive/
├── core/
│   ├── packet.py           # Packet serialization / deserialization
│   ├── protocol.py         # Protocol constants and handshake logic
│   ├── router.py           # TCP packet router / switchboard
│   └── connection_pool.py  # Async connection management
├── nodes/
│   ├── base_node.py        # Abstract AI node
│   ├── alpha_node.py       # Decomposition agent
│   ├── beta_node.py        # Critique & elaboration agent
│   └── gamma_node.py       # Aggregator / synthesizer agent
├── protocols/
│   ├── handshake.py        # Node registration handshake
│   ├── heartbeat.py        # Keep-alive heartbeat protocol
│   └── compression.py      # Payload compression (zlib/lz4)
├── consensus/
│   ├── raft.py             # Simplified Raft leader election
│   └── vote.py             # Voting & quorum primitives
├── dashboard/
│   ├── terminal_ui.py      # Rich terminal matrix display
│   └── http_monitor.py     # HTTP status endpoint
├── tests/
│   ├── test_packet.py
│   ├── test_router.py
│   └── test_consensus.py
├── config/
│   └── hive_config.py      # Central configuration
├── scripts/
│   ├── launch_hive.py      # Orchestrates all nodes
│   └── send_query.py       # CLI query sender
├── logs/                   # Auto-generated packet logs
├── requirements.txt
└── README.md
```

## Design Decisions

- **TCP over UDP**: Reliability matters more than speed for multi-hop AI reasoning. Packet loss would corrupt reasoning chains.
- **Custom binary framing**: Avoids HTTP overhead. Packets include a 4-byte magic number for corruption detection.
- **Async I/O**: All nodes use `asyncio` — thousands of concurrent connections on a single thread.
- **Groq inference**: Sub-second LLM responses are essential. A 3-second LLM call would make socket latency irrelevant.
- **Raft for leader election**: When the primary aggregator (Gamma) goes down, nodes vote to elect a new one.

## Future Expansion

- Add "noisy channel" middleware that randomly drops or corrupts packets
- Implement payload compression negotiation during handshake
- Add Byzantine fault tolerance (BFT) consensus
- Simulate WAN latency with `tc` (Linux traffic control)
