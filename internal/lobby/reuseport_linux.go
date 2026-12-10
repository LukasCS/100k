//go:build linux

package lobby

import (
	"context"
	"net"
	"syscall"
)

const soReusePort = 0xf // SO_REUSEPORT on Linux

// Listen opens a TCP listener. With reusePort, several processes can listen on the
// same port and the kernel spreads new connections between them.
func Listen(addr string, reusePort bool) (net.Listener, error) {
	lc := net.ListenConfig{}
	if reusePort {
		lc.Control = func(network, address string, c syscall.RawConn) error {
			var serr error
			err := c.Control(func(fd uintptr) {
				serr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, soReusePort, 1)
			})
			if err != nil {
				return err
			}
			return serr
		}
	}
	return lc.Listen(context.Background(), "tcp", addr)
}

// ReusePortSupported says whether the fleet mode can run here.
const ReusePortSupported = true
