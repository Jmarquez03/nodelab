<p align="center"><img src="docs/logo.svg" width="96" height="96" alt="nodelab logo: five nodes whose edges spell N and L"></p>

# nodelab

A local lab for building, running, and breaking real distributed systems on one or a few machines.
Every node is a real process or Docker container; every edge is a proxy that shows the traffic and injects faults.

See [DESIGN.md](DESIGN.md) for the full design. Licensed under Apache-2.0.

## Download (Windows)

Get `nodelab.exe` from [Releases](https://github.com/Jmarquez03/nodelab/releases) and double-click it. The setup
wizard takes it from there. `nodelab version` prints which build you have.

## Build and run (Windows)

Needs Go 1.27+ and Node 22+.

```powershell
npm --prefix web install
npm --prefix web run build
go build -o nodelab.exe .
.\nodelab.exe server
```

Or just double-click `nodelab.exe`: it starts the server and opens the UI (or, if nodelab is already running, opens that).

The first time, a setup wizard checks for Docker and offers to install Docker Desktop (with winget) or download the
workload image, lets you run nodes as Docker containers or plain processes, can add the Windows Firewall rule other
machines need to join (it asks for admin), and loads a starter lab. Your choices are saved in `%APPDATA%\nodelab\settings.json`;
the **Setup** button reopens the wizard.

Open http://127.0.0.1:7070 and press **Start**. The `web-tier` template (`client → lb → web1..3`) is preloaded;
with nothing selected, the side panel loads other templates (`load-test`, `flaky-network`, `databases`)
and saves or opens your lab as a `*.nodelab.yaml` file. `.\nodelab.exe server mylab.nodelab.yaml` starts with a saved lab.

Click a node for its traffic, CPU and memory, logs, a terminal, its settings, and scaling its group
(`web1, web2, ...`). Node faults: **Kill** (a crash), **Stop** (SIGTERM, or Ctrl+Break for a process, so it can finish
requests in flight; killed after 10 s), and **Pause** (frozen: callers hang instead of failing fast). Stop and Pause work
for nodes on this machine for now. Click an edge to add latency and jitter, drop messages, cap bandwidth, or partition it.

Built-in roles: `client`, `load` (virtual users with ramp, spike and wave patterns), `lb`, `web`
(fails with 503 while any node it connects to stops answering), `postgres` and `redis` (Docker, with data volumes).
Your own images and commands work too; nodes find their peers in `NODELAB_PEERS`.

Nodes run as Docker containers or processes, as chosen in the wizard; before that, as containers when Docker and the
workload image are present. In process mode the templates that need Docker (databases) are marked.
To build the image locally:

```powershell
docker build -t ghcr.io/jmarquez03/nodelab:latest .
```

## Use it from an AI (MCP)

With the server running, nodelab is an MCP server: an AI client can build a lab, run load, inject faults,
and read metrics, messages and logs to diagnose what broke. Every tool mirrors the HTTP API.

Claude Code, over HTTP:

```powershell
claude mcp add --transport http nodelab http://127.0.0.1:7070/mcp
```

Clients that only speak stdio can run `nodelab mcp`, which forwards to the running server:

```json
{ "mcpServers": { "nodelab": { "command": "C:\\path\\to\\nodelab.exe", "args": ["mcp"] } } }
```

Tools: `get_topology`, `load_topology`, `create_node`, `update_node`, `delete_node`, `connect`, `disconnect`,
`scale_group`, `start_simulation`, `stop_simulation`, `kill_node`, `restart_node`, `inject_fault`, `clear_fault`,
`start_load`, `stop_load`, `get_logs`, `get_metrics`, `get_messages`, `list_hosts`, `exec_in_node`.

The endpoint only answers requests from this machine.

## Add another machine (M4)

`nodelab server` also listens on port 7071 for agents on other machines and prints a join command:

```
other machines join with: nodelab agent --join 192.168.1.20:7071 --token 3f9c…e1.8a41…07
```

Run that on the other machine with the same `nodelab.exe`. Windows asks once to allow nodelab through the firewall on the server; allow private networks. The agent sends a heartbeat every second, and the server marks a machine lost after 3 s of silence. Joined machines appear under `hosts` in `/api/state`, at `/api/hosts`, and in the `list_hosts` MCP tool.

The token holds a secret and the fingerprint of the server's self-signed certificate. The agent refuses any server whose certificate doesn't match, and the server refuses heartbeats without the secret. Both are stored in `%APPDATA%\nodelab`; delete that folder to make a new token.

Put a node on a joined machine with `host` (in a lab file, the API, or `create_node`):

```yaml
nodes:
  - {id: web2, role: web, host: box2}
```

The server sends each agent the nodes placed on it in its heartbeat reply; the agent starts them (as processes or containers, with the same `nodelab.exe` or Docker image), reports their ports, exits and output, and stops them when the lab stops or the agent quits. Logs, kill, restart and moving work for remote nodes; the terminal and resource views are for this machine only so far. Proxies stay on the server, so every message still passes through one place where faults apply: a remote node calls the server's LAN address, and the proxy calls the remote node at its machine's address. Those proxies and remote nodes listen on the LAN.

To move a node, pick a machine under **Runs on** in its panel (shown once a second machine joins), call `POST /api/nodes/{id}/host`, or use `update_node` with `host`. A running node restarts on the new machine. Data in a volume stays on the old one. The side panel lists every machine and shows the join command when nothing is selected.

**Unplug a machine and watch failover.** When an agent goes quiet for 3 s, its machine shows as lost and so do its nodes: grey and dotted, with a note in the panel. Proxies to them fail like they would for any dead node, so a load balancer routes around them. When the machine's heartbeats return, its lost nodes start again by themselves. If the agent kept running through the outage, it stops the old copies first. Starting a lab while a machine is lost doesn't fail: its nodes wait as lost until it reconnects.

## Test

```powershell
go test ./...
```

The tests start real nodes: they kill one mid-traffic, partition edges, scale groups, drive the MCP tools
through a build-and-diagnose run, and (with Docker) check volumes, PostgreSQL and Redis through the TCP proxy.

CI runs these on Windows for every pull request and push to `main`, plus `gofmt` and `go vet`. Docker tests
skip there (the runner has no Linux containers), so run them locally before a release.

## Release

```powershell
git tag v0.1.0-beta.1
git push origin v0.1.0-beta.1
```

The release workflow tests and builds `nodelab.exe` (stamped with the tag), publishes it on GitHub Releases (a tag
with a `-` such as `-beta.1` becomes a pre-release), and pushes the workload image to
`ghcr.io/jmarquez03/nodelab` as `latest` and the tag. After the first push, make the package public once
(GitHub → your profile → Packages → nodelab → Package settings → Change visibility); new packages start private,
and the wizard's image download needs it public.

## UI development

Run `nodelab server`, then `npm --prefix web run dev` for hot reload on http://localhost:5173.
