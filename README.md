# nodelab

A local lab for building, running, and breaking real distributed systems on one or a few machines.
Every node is a real process or Docker container; every edge is a proxy that shows the traffic and injects faults.

See [DESIGN.md](DESIGN.md) for the full design. Licensed under Apache-2.0.

## Build and run (Windows)

Needs Go 1.27+ and Node 22+.

```powershell
npm --prefix web install
npm --prefix web run build
go build -o nodelab.exe .
.\nodelab.exe server
```

Open http://127.0.0.1:7070 and press **Start**. A demo `client → lb → web1..3` is preloaded.
Click a node to kill or restart it; click an edge to add latency, drop messages, or partition it.

Nodes run as Docker containers when Docker and the workload image are present, otherwise as processes.
To build the image locally:

```powershell
docker build -t ghcr.io/jmarquez03/nodelab:latest .
```

## Test

```powershell
go test ./...
```

The integration test starts real node processes, kills one mid-traffic, and partitions an edge.

## UI development

Run `nodelab server`, then `npm --prefix web run dev` for hot reload on http://localhost:5173.
