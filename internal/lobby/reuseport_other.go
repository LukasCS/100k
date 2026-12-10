//go:build !linux

package lobby

import (
	"errors"
	"net"
)

// Listen opens a TCP listener. Sharing a port between processes is Linux only.
func Listen(addr string, reusePort bool) (net.Listener, error) {
	if reusePort {
		return nil, errors.New("sharing one port between processes needs Linux")
	}
	return net.Listen("tcp", addr)
}

// ReusePortSupported says whether the fleet mode can run here.
const ReusePortSupported = false
