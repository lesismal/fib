package bittorrent

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"strconv"
	"time"

	"github.com/lesismal/fib"
	"github.com/lesismal/fib/sidepool"
)

// errURLFiltered fails the dial of a tracker or web seed none of whose
// addresses Config.URLFilter grants.
var errURLFiltered = errors.New("bittorrent: every address of the tracker or web seed refused by URLFilter")

// urlDial is the HTTP client's Dial with Config.URLFilter set: it resolves
// the host of addr itself, asks URLFilter about each address in turn, and
// dials the first it grants, by its address, so that what is connected to
// is what URLFilter granted. TLS still names the host, which the HTTP client
// takes from addr before it dials. A name is resolved on the client pool,
// handed there by the engine's loop as the engine's own dials are, so the
// dial never waits on DNS, nor submits to the pool from a task of its own.
func (c *Client) urlDial(engine *fib.Engine, network, addr string, timeout time.Duration,
	handler fib.Handler, done func(*fib.Connection, error)) error {
	host, portText, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil {
		return errors.New("bittorrent: invalid port " + strconv.Quote(portText))
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		granted, err := c.urlGrant([]netip.Addr{ip}, uint16(port))
		if err != nil {
			return err
		}
		return engine.DialWithHandler(network, granted.String(), timeout, handler, done)
	}
	var deadline time.Time
	if timeout > 0 {
		deadline = time.Now().Add(timeout)
	}
	return engine.TryHand(sidepool.Client(), func() {
		ctx := context.Background()
		if !deadline.IsZero() {
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, deadline)
			defer cancel()
		}
		ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		var granted netip.AddrPort
		if err == nil {
			granted, err = c.urlGrant(ips, uint16(port))
		}
		if err == nil {
			remaining := timeout
			if !deadline.IsZero() {
				if remaining = time.Until(deadline); remaining <= 0 {
					remaining = time.Millisecond
				}
			}
			if err = engine.DialWithHandler(network, granted.String(), remaining, handler, done); err == nil {
				return
			}
		}
		done(nil, err)
	})
}

// urlGrant returns the first of ips, IPv4 ones first as the net package's
// dial takes them, with port, that URLFilter grants, or errURLFiltered. An
// unspecified address is asked about, and dialed, as the loopback address a
// connect to it reaches.
func (c *Client) urlGrant(ips []netip.Addr, port uint16) (netip.AddrPort, error) {
	for _, v4 := range [...]bool{true, false} {
		for _, ip := range ips {
			if ip = ip.Unmap(); ip.Is4() != v4 {
				continue
			}
			if ip.IsUnspecified() {
				ip = netip.IPv6Loopback()
				if v4 {
					ip = netip.AddrFrom4([4]byte{127, 0, 0, 1})
				}
			}
			if addr := netip.AddrPortFrom(ip, port); c.cfg.URLFilter(addr) {
				return addr, nil
			}
		}
	}
	return netip.AddrPort{}, errURLFiltered
}
