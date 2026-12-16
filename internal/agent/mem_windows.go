package agent

import (
	"syscall"
	"unsafe"
)

// MemMB returns this machine's physical memory, or 0 if Windows won't say.
func MemMB() int {
	var m struct {
		length, load                         uint32
		total, avail, totalPage, availPage   uint64
		totalVirtual, availVirtual, availExt uint64
	}
	m.length = uint32(unsafe.Sizeof(m))
	r, _, _ := syscall.NewLazyDLL("kernel32.dll").NewProc("GlobalMemoryStatusEx").Call(uintptr(unsafe.Pointer(&m)))
	if r == 0 {
		return 0
	}
	return int(m.total >> 20)
}
