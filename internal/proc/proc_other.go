//go:build !linux

// Package proc holds process helpers.
package proc

import "os/exec"

// DieWithParent does nothing outside Linux.
func DieWithParent(c *exec.Cmd) {}
