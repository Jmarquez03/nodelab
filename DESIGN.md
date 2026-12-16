# nodelab — Design

A local lab for building, running, and breaking **real** distributed systems on one or a few machines. Nodes are real containers/processes talking over real sockets; the app watches and manipulates the traffic between them.

## Goals

1. **Now:** portfolio piece and learning tool. Success = live demo: "5-node Raft KV store I wrote; kill the leader mid-write; watch re-election with no data loss."
2. **Later:** product. Public LinkedIn beta at end of M5, then open-core.

## Decisions

| # | Area | Decision |
|---|------|----------|
| 1 | Goal | Portfolio first, built to grow into a product |
| 2 | Realism | Real nodes (no discrete-event simulation) |
| 3 | Node types | Docker containers (default), local processes (fallback). VMs and cloud out of scope |
| 4 | Stack | Go control plane + React web UI on localhost, live updates over Server-Sent Events (commands are plain HTTP POSTs). No desktop wrapper |
| 5 | Builder | Claude builds the platform; owner reviews each milestone PR |
| 6 | Traffic capture | Per-node proxy owned by the agent. HTTP/gRPC parsed into messages; raw TCP shown as byte streams. Same proxy does fault injection |
| 7 | Multi-host | One binary `nodelab`. `nodelab server` (control plane, UI, MCP, plus built-in agent). `nodelab agent --join <addr> --token <t>` on other machines. Agents report CPU/RAM, host many nodes or run as a single node. Node traffic flows proxy-to-proxy across hosts, never through the server. Heartbeats: lost agent → host and its nodes marked failed. v1 = same LAN; Tailscale later |
| 8 | Default runtime | Docker. First-run wizard installs Docker; user may opt out → processes become default. Both behind one node interface: create, start, stop, kill, pause, logs, exec |
| 9 | Workloads | Built-in library (Go, role via flags/env) + bring-your-own command or image. Templates (client-server, P2P, cluster, cloud-like) are saved graphs of these |
| 10 | Who writes what | Claude: platform + reference workloads (load balancer, MapReduce, gossip, chat). **Owner writes the Raft KV store**; Claude reviews and hints only |
| 11 | License | Public GitHub repo, Apache-2.0 core. Paid features later in a separate closed repo |
| 12 | Start button | Design mode → Start: validate, place, start proxies, start nodes in dependency order, start load. Live edits while running (scale out/in). Stop tears down |
| 13 | Faults v1 | Kill (SIGKILL), graceful stop, pause/freeze, restart, latency/jitter, % message drop, partition (cut link or split groups), bandwidth cap, host disconnect. Later: scripted chaos, clock skew, disk faults |
| 14 | Visualization | Animated dots below ~20 msg/s per edge, thickness + rate label above. Click edge → live message inspector. Recent events kept in memory (SQLite event log deferred until replay is built) |
| 15 | Load | Load-generator node on the graph: N virtual users, scripted request mix, think time, constant/ramp/spike/wave. Reports RPS, p50/p99, error rate |
| 16 | Admin panel | Per node: logs, metrics, in-browser terminal, edit env/config/command + restart, move host, CPU/mem limits (containers), scale group |
| 17 | MCP | Tools mirror the HTTP API 1:1: `get_topology`, `create_node`, `delete_node`, `connect`, `disconnect`, `update_node`, `scale_group`, `start_simulation`, `stop_simulation`, `inject_fault`, `clear_fault`, `start_load`, `stop_load`, `get_logs`, `get_metrics`, `get_messages`, `list_hosts`, `exec_in_node`. Streamable HTTP + `nodelab mcp` stdio bridge |
| 18 | Persistence | Topologies as `*.nodelab.yaml` (git-friendly, AI-editable). Templates ship as YAML. Runtime state in memory |
| 19 | Discovery | Env at start: `NODELAB_NODE_ID`, `NODELAB_PORT`, `NODELAB_LISTEN` (address to bind), `NODELAB_PEERS` (proxy addresses), `NODELAB_AGENT`. Live membership via `GET $NODELAB_AGENT/peers`. Gossip/Raft may run their own |
| 20 | Platform | Windows only for v1 (both owner machines are Windows). Linux/macOS before beta |
| 21 | Docker install | Detect existing Docker; else `winget install Docker.DockerDesktop` with license notice (free for personal/small business). Own WSL2 Docker Engine distro before commercial sale |
| 22 | Distribution | Single `nodelab.exe` with embedded UI, GitHub Releases. First run opens browser wizard: Docker check/install → process fallback choice → firewall rule → sample template |
| 23 | Container networking | Proxies run in the agent process on the host. Containers reach them via `host.docker.internal`. Cross-host via LAN IPs. No overlay network |
| 24 | Workload images | All built-in workloads in one Go binary → one ~15 MB image on GHCR, pulled at setup (clear error if offline). Process mode runs the same binary natively |
| 25 | Milestones | See below |
| 26 | Testing | Go unit tests (placement, fault rules, membership) + integration tests with real nodes asserting faults take effect. GitHub Actions on Windows with process nodes; Docker tests local. One PR per milestone |
| 27 | Security | UI and MCP bound to localhost, no login. Agent port on LAN, join token + TLS required. No telemetry |
| 28 | Toolchain | Claude installs Go via winget. Owner installs Docker Desktop (admin, may reboot). Virtualization confirmed on (hypervisor present) |
| 29 | Databases | PostgreSQL and Redis as built-in node types (official Docker images, Docker runtime only). Each gets a named Docker volume so data survives Kill/Restart; Delete node asks before removing the volume. Edges into them use the proxy's raw TCP mode: latency, connection drops and partitions apply; the message log shows connections and bytes, not queries. Peers see them as `NODELAB_PEERS` entries like any node. No built-in `store` role: the owner's Raft KV store is the distributed database |
| 30 | Agents (M4) | Agents dial the server's agent port (`:7071`, LAN) over TLS. The join token is `<secret>.<cert sha256>`: the agent pins the server's self-signed cert, the server checks the secret. Cert and token live in the user config dir so joins survive restarts. Heartbeat every 1 s; a host silent for 3 s is lost |
| 31 | Host loss (M4) | Nodes on a lost host are marked lost, not rescheduled: failover is the workload's job (lb, Raft), which is what the lab exists to show. Placement is an explicit `host` per node; empty means this machine. Tested with a second agent on loopback. For now proxies stay on the server (not per host as #23 says): one place applies faults, at the cost of an extra hop for remote-to-remote edges |

## Milestones

| | Scope | Demo |
|---|-------|------|
| M1 | Single host: Docker nodes, proxies, live graph, Start/Stop, kill / partition / latency | Kill a node mid-job and watch traffic reroute |
| M2 | Admin panel (logs, metrics, terminal, edit), YAML save/load, templates, load generator, raw TCP proxy mode, PostgreSQL and Redis nodes with volumes | Ramp load, scale web tier 3 → 6; kill Postgres mid-load and watch the web tier fail and recover |
| M3 | MCP server + stdio bridge | AI builds a cluster and diagnoses a broken node |
| M4 | `nodelab agent` on a second machine, cross-host placement, heartbeats | Unplug the laptop, watch failover |
| M5 | Setup wizard, process fallback, polish | LinkedIn beta |

Owner starts the Raft KV store after M1.

## Out of scope for v1

VM nodes, cloud free-tier nodes, cross-network hosts (Tailscale), timeline replay, scripted chaos, clock skew, disk faults, Docker Engine-in-WSL, Linux/macOS builds, offline image build, telemetry, auth beyond localhost.
