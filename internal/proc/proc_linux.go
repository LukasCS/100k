//go:build linux

// Package proc holds process helpers.
package proc

import (
	"os/exec"
	"syscall"
)

// DieWithParent makes the child get SIGTERM if the parent process ends, so a
// crashed or killed parent never leaves server or load processes behind.
func DieWithParent(c *exec.Cmd) {
	c.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGTERM}
}
