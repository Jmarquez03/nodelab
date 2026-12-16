//go:build !windows

package agent

// MemMB is Windows-only for now (DESIGN #20); other platforms report 0.
func MemMB() int { return 0 }
