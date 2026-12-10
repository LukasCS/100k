//go:build linux

package main

import "syscall"

// dialControl sets IP_BIND_ADDRESS_NO_PORT, so the kernel picks the source port
// when it connects and can reuse a port for different destinations.
func dialControl(network, address string, rc syscall.RawConn) error {
	return rc.Control(func(fd uintptr) {
		syscall.SetsockoptInt(int(fd), syscall.IPPROTO_IP, 24, 1)
	})
}
