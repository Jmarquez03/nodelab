package sim

import (
	"cmp"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Spec is everything a machine needs to start one node. The server builds it; this machine or an agent runs it.
type Spec struct {
	ID       string            `json:"id"`
	Gen      int               `json:"gen"` // bumps on every start, so an agent can tell a restart from the run it has
	Runtime  string            `json:"runtime"`
	Role     string            `json:"role,omitempty"`    // process with no command: the work binary runs this role
	Command  []string          `json:"command,omitempty"` // process: the command; docker: arguments for the image
	Image    string            `json:"image,omitempty"`
	Port     string            `json:"port,omitempty"` // docker: the port inside the container
	Env      map[string]string `json:"env"`
	Volume   string            `json:"volume,omitempty"` // docker: "<volume>:<path>"
	CPUs     float64           `json:"cpus,omitempty"`
	MemoryMB int               `json:"memoryMb,omitempty"`
	Bind     string            `json:"bind,omitempty"`  // address to listen on; empty is loopback. Remote nodes get the LAN so proxies here reach them
	Peers    map[string]string `json:"peers,omitempty"` // live peers, served by the agent at /api/peers
}

// Proc is a started node: a process or a container on this machine.
type Proc struct {
	Port   int // where this machine reaches it
	cmd    *exec.Cmd
	done   chan struct{} // process: closed when it exits
	name   string        // docker: container name
	paused bool
}

func (p *Proc) Kill() {
	if p.cmd != nil {
		p.cmd.Process.Kill() // works on a suspended process too
	} else {
		if p.paused {
			exec.Command("docker", "unpause", p.name).Run() // docker refuses to kill a paused container
		}
		exec.Command("docker", "kill", p.name).Run()
	}
}

// Pause freezes the node (docker pause, or suspending the process) or thaws it.
func (p *Proc) Pause(on bool) error {
	if on == p.paused {
		return nil
	}
	if p.cmd != nil {
		if err := suspend(p.cmd.Process, on); err != nil {
			return err
		}
	} else {
		verb := map[bool]string{true: "pause", false: "unpause"}[on]
		if out, err := exec.Command("docker", verb, p.name).CombinedOutput(); err != nil {
			return fmt.Errorf("docker %s: %s", verb, strings.TrimSpace(string(out)))
		}
	}
	p.paused = on
	return nil
}

// Stop asks the node to shut down (SIGTERM, or Ctrl+Break for a process) and kills it after grace.
// Resume a paused node first: a frozen node cannot handle the signal.
func (p *Proc) Stop(grace time.Duration) {
	if p.cmd == nil {
		exec.Command("docker", "stop", "-t", strconv.Itoa(int(grace.Seconds())), p.name).Run()
		return
	}
	if interrupt(p.cmd.Process) != nil {
		p.Kill() // e.g. nodelab has no console to send Ctrl+Break through
		return
	}
	select {
	case <-p.done:
	case <-time.After(grace):
		p.Kill()
	}
}

// Launch starts s, sending its output to out. exited runs once, when it stops for any reason.
// workCmd is this machine's command for built-in roles; the role is appended.
func Launch(s Spec, workCmd []string, out io.Writer, exited func()) (*Proc, error) {
	env := map[string]string{}
	for k, v := range s.Env {
		env[k] = v
	}
	bind := cmp.Or(s.Bind, "127.0.0.1")
	p := &Proc{}
	if s.Runtime == "process" {
		port, err := freePort()
		if err != nil {
			return nil, err
		}
		p.Port = port
		env["NODELAB_PORT"] = strconv.Itoa(port)
		env["NODELAB_LISTEN"] = bind + ":" + strconv.Itoa(port)
		args := s.Command
		if len(args) == 0 {
			args = append(slices.Clone(workCmd), s.Role)
		}
		p.cmd = exec.Command(args[0], args[1:]...)
		p.cmd.Env = os.Environ()
		for k, v := range env {
			p.cmd.Env = append(p.cmd.Env, k+"="+v)
		}
		p.cmd.Stdout, p.cmd.Stderr = out, out
		p.cmd.SysProcAttr = procAttr()
		p.done = make(chan struct{})
		if err := p.cmd.Start(); err != nil {
			return nil, err
		}
		go func() { p.cmd.Wait(); close(p.done); exited() }()
		return p, nil
	}

	p.name = "nodelab-" + s.ID
	env["NODELAB_AGENT"] = strings.Replace(env["NODELAB_AGENT"], "127.0.0.1", "host.docker.internal", 1)
	env["NODELAB_PORT"] = s.Port
	env["NODELAB_LISTEN"] = "0.0.0.0:" + s.Port
	exec.Command("docker", "rm", "-f", p.name).Run() // clear a leftover from a crash or a restart
	args := []string{"run", "-d", "--rm", "--name", p.name, "-p", bind + "::" + s.Port}
	if s.Volume != "" {
		args = append(args, "-v", s.Volume) // Docker creates the volume on first use
	}
	if s.CPUs > 0 {
		args = append(args, "--cpus", strconv.FormatFloat(s.CPUs, 'f', -1, 64))
	}
	if s.MemoryMB > 0 {
		args = append(args, "--memory", strconv.Itoa(s.MemoryMB)+"m")
	}
	for k, v := range env {
		args = append(args, "-e", k+"="+v)
	}
	args = append(append(args, s.Image), s.Command...)
	if out, err := exec.Command("docker", args...).CombinedOutput(); err != nil {
		return nil, fmt.Errorf("docker run: %s", strings.TrimSpace(string(out)))
	}
	po, err := exec.Command("docker", "port", p.name, s.Port).Output()
	if err != nil {
		return nil, fmt.Errorf("docker port: %w", err)
	}
	line := strings.TrimSpace(strings.SplitN(string(po), "\n", 2)[0]) // e.g. 127.0.0.1:54321
	if p.Port, err = strconv.Atoi(line[strings.LastIndex(line, ":")+1:]); err != nil {
		return nil, fmt.Errorf("docker port output %q: %w", line, err)
	}
	// shortcut: a container that exits within milliseconds is removed (--rm) before this attaches, so its output is lost
	follow := exec.Command("docker", "logs", "-f", p.name)
	follow.Stdout, follow.Stderr = out, out
	if follow.Start() == nil {
		go follow.Wait() // ends when the container goes away
	}
	go func() { exec.Command("docker", "wait", p.name).Run(); exited() }()
	return p, nil
}
