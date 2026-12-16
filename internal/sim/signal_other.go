//go:build !windows

package sim

import (
	"os"
	"syscall"
)

func procAttr() *syscall.SysProcAttr { return nil }

func interrupt(p *os.Process) error { return p.Signal(syscall.SIGTERM) }

func suspend(p *os.Process, on bool) error {
	if on {
		return p.Signal(syscall.SIGSTOP)
	}
	return p.Signal(syscall.SIGCONT)
}
