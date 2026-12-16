package sim

import (
	"os"
	"syscall"

	"golang.org/x/sys/windows"
)

// procAttr puts each process node in its own group, so Ctrl+Break reaches only that node.
func procAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{CreationFlags: windows.CREATE_NEW_PROCESS_GROUP}
}

// interrupt asks a process node to stop: Ctrl+Break, which Go programs see as os.Interrupt.
func interrupt(p *os.Process) error {
	return windows.GenerateConsoleCtrlEvent(windows.CTRL_BREAK_EVENT, uint32(p.Pid))
}

var ntdll = windows.NewLazySystemDLL("ntdll.dll")

// suspend freezes or thaws every thread of a process node.
func suspend(p *os.Process, on bool) error {
	h, err := windows.OpenProcess(windows.PROCESS_SUSPEND_RESUME, false, uint32(p.Pid))
	if err != nil {
		return err
	}
	defer windows.CloseHandle(h)
	call := ntdll.NewProc("NtResumeProcess")
	if on {
		call = ntdll.NewProc("NtSuspendProcess")
	}
	if status, _, _ := call.Call(uintptr(h)); status != 0 {
		return windows.NTStatus(status)
	}
	return nil
}
