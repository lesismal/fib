package core

import (
	"syscall"

	"github.com/lesismal/fib/internal/sys"
)

// SetDontFragment has the datagrams of a UDP connection sent whole or not at
// all: with the Don't Fragment bit over IPv4, and never fragmented by this
// host over IPv6, so that a datagram too large for the path is dropped on the
// way rather than delivered in pieces. This is what path MTU discovery above
// it, QUIC's, needs; the default, fragmenting a datagram that does not fit,
// is better for most else.
//
// A peer of a UDP listener sends through the listener's socket, so the
// option holds for every peer of it. It reports ErrNotUDP on a connection
// that is not UDP.
func (c *Connection) SetDontFragment() error {
	if c.udp == nil {
		return ErrNotUDP
	}
	if l := c.udp.listener; l != nil {
		return sys.SetDontFragment(l.fd)
	}
	// Under c.mu, which detach takes to give the socket up, so that the
	// option is never set on a socket that has since been closed and its
	// handle reused.
	c.mu.Lock()
	defer c.mu.Unlock()
	fd := c.socket()
	if fd == syscall.InvalidHandle {
		return syscall.EBADF
	}
	return sys.SetDontFragment(fd)
}
