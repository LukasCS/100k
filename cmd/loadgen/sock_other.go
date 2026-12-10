//go:build !linux

package main

import "syscall"

// dialControl does nothing outside Linux.
var dialControl func(network, address string, rc syscall.RawConn) error
