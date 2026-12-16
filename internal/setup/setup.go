// Package setup backs the first-run wizard: what this machine has (Docker, the workload image, the firewall
// rule), the one-off jobs that fix each, and the choices the wizard saves.
package setup

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Settings are the wizard's saved choices.
type Settings struct {
	Runtime string `json:"runtime,omitempty"` // docker or process; empty means detect at start
	Done    bool   `json:"done"`
}

// Status is what the wizard shows.
type Status struct {
	Done            bool   `json:"done"`
	Runtime         string `json:"runtime"`
	DockerInstalled bool   `json:"dockerInstalled"` // the docker CLI is on PATH
	DockerRunning   bool   `json:"dockerRunning"`   // the engine answers
	Image           bool   `json:"image"`           // the workload image is pulled
	Firewall        bool   `json:"firewall"`        // other machines may reach this one (only needed for agents)
	Job             *Job   `json:"job,omitempty"`
}

// Job is a setup step that takes a while: installing Docker, pulling the image, adding the firewall rule.
type Job struct {
	Name    string `json:"name"`
	Running bool   `json:"running"`
	Output  string `json:"output,omitempty"`
	Error   string `json:"error,omitempty"`
}

type Setup struct {
	Dir   string // settings folder, %APPDATA%\nodelab
	Image string // workload image
	Exe   string // nodelab.exe, which the firewall rule allows

	mu  sync.Mutex
	job *Job
	out *bytes.Buffer
}

func (s *Setup) file() string { return filepath.Join(s.Dir, "settings.json") }

func (s *Setup) Load() Settings {
	var st Settings
	if b, err := os.ReadFile(s.file()); err == nil {
		json.Unmarshal(b, &st)
	}
	if st.Runtime != "docker" && st.Runtime != "process" {
		st.Runtime = ""
	}
	return st
}

func (s *Setup) Save(st Settings) error {
	if st.Runtime != "docker" && st.Runtime != "process" {
		return errors.New("runtime must be docker or process")
	}
	if err := os.MkdirAll(s.Dir, 0o700); err != nil {
		return err
	}
	b, _ := json.MarshalIndent(st, "", "  ")
	return os.WriteFile(s.file(), b, 0o600)
}

// Check looks at this machine. It takes a few seconds when Docker is installed but not running.
func (s *Setup) Check() Status {
	st := Status{Done: s.Load().Done}
	_, err := exec.LookPath("docker")
	st.DockerInstalled = err == nil
	if st.DockerInstalled {
		st.DockerRunning = quiet(10*time.Second, "docker", "info") == nil
		st.Image = st.DockerRunning && quiet(10*time.Second, "docker", "image", "inspect", s.Image) == nil
	}
	st.Firewall = quiet(5*time.Second, "netsh", "advfirewall", "firewall", "show", "rule", "name=nodelab") == nil
	s.mu.Lock()
	if s.job != nil {
		j := *s.job
		j.Output = tail(s.out.String(), 4000)
		st.Job = &j
	}
	s.mu.Unlock()
	return st
}

func quiet(timeout time.Duration, name string, args ...string) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return exec.CommandContext(ctx, name, args...).Run()
}

func tail(s string, n int) string {
	if len(s) > n {
		return "…" + s[len(s)-n:]
	}
	return s
}

// Command is what a job runs. The wizard explains each before the person starts it.
func (s *Setup) Command(name string) (*exec.Cmd, error) {
	switch name {
	case "docker": // Docker Desktop's installer asks for admin itself and may want a restart
		return exec.Command("winget", "install", "--exact", "--id", "Docker.DockerDesktop",
			"--accept-package-agreements", "--accept-source-agreements", "--disable-interactivity"), nil
	case "image":
		return exec.Command("docker", "pull", s.Image), nil
	case "firewall": // netsh needs admin, so this shows a Windows UAC prompt
		rule := fmt.Sprintf(`advfirewall firewall add rule name=nodelab dir=in action=allow enable=yes profile=private program="%s"`, s.Exe)
		return exec.Command("powershell", "-NoProfile", "-Command",
			"$p = Start-Process netsh -Verb RunAs -Wait -PassThru -ArgumentList '"+strings.ReplaceAll(rule, "'", "''")+"'; exit $p.ExitCode"), nil
	}
	return nil, fmt.Errorf("no setup job %q", name)
}

// Start runs a job in the background. One at a time.
func (s *Setup) Start(name string) error {
	cmd, err := s.Command(name)
	if err != nil {
		return err
	}
	return s.run(name, cmd)
}

func (s *Setup) run(name string, cmd *exec.Cmd) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.job != nil && s.job.Running {
		return fmt.Errorf("%s is still running", s.job.Name)
	}
	s.job, s.out = &Job{Name: name, Running: true}, &bytes.Buffer{}
	w := &lockedWriter{mu: &s.mu, b: s.out}
	cmd.Stdout, cmd.Stderr = w, w
	if err := cmd.Start(); err != nil {
		s.job.Running, s.job.Error = false, err.Error()
		return nil // reported through Check, like a failure while running
	}
	job := s.job
	go func() {
		err := cmd.Wait()
		s.mu.Lock()
		defer s.mu.Unlock()
		job.Running = false
		if err != nil {
			job.Error = err.Error()
		}
	}()
	return nil
}

type lockedWriter struct {
	mu *sync.Mutex
	b  *bytes.Buffer
}

func (w *lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.b.Len() < 1<<20 {
		w.b.Write(p)
	}
	return len(p), nil
}
