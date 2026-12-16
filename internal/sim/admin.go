package sim

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"time"
)

// container returns the name of a node's running container.
func (l *Lab) container(id string) (string, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	n, in := l.nodes[id], l.inst[id]
	switch {
	case n == nil:
		return "", fmt.Errorf("no node %q", id)
	case n.Runtime != "docker":
		return "", fmt.Errorf("%s is a process on this machine, not a container; use your own terminal", id)
	case in == nil:
		return "", fmt.Errorf("%s is not running", id)
	}
	if in.proc == nil {
		return "", fmt.Errorf("%s runs on %s; the terminal and resources work only for nodes on this machine for now", id, in.host)
	}
	return in.proc.name, nil
}

// Exec runs one shell command inside a node's container and returns its combined output.
// shortcut: one command at a time, no interactive programs; a PTY over a websocket would allow them.
func (l *Lab) Exec(id, command string) (string, error) {
	name, err := l.container(id)
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", "exec", name, "sh", "-c", command).CombinedOutput()
	if len(out) > 64<<10 {
		out = append(out[:64<<10], "\n... output cut at 64 KB"...)
	}
	switch {
	case ctx.Err() != nil:
		return string(out), fmt.Errorf("stopped after 15s")
	case err != nil && strings.Contains(string(out), "executable file not found"):
		return string(out), fmt.Errorf("this image has no shell (sh)")
	case err != nil:
		return string(out), fmt.Errorf("exit: %v", err) // the command's own failure; its output is still useful
	}
	return string(out), nil
}

// Stats is a node's container CPU and memory use, as Docker formats them.
type Stats struct {
	CPU    string `json:"cpu"`    // e.g. "1.25%", 100% = one core
	Memory string `json:"memory"` // e.g. "12.3MiB / 256MiB"
}

func (l *Lab) Stats(id string) (Stats, error) {
	name, err := l.container(id)
	if err != nil {
		return Stats{}, err
	}
	out, err := exec.Command("docker", "stats", "--no-stream", "--format", "{{.CPUPerc}}|{{.MemUsage}}", name).Output()
	cpu, mem, ok := strings.Cut(strings.TrimSpace(string(out)), "|")
	if err != nil || !ok {
		return Stats{}, fmt.Errorf("docker stats: %v %s", err, out)
	}
	return Stats{CPU: cpu, Memory: mem}, nil
}
