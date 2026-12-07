//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

package core

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"syscall"

	"github.com/lesismal/fib/internal/listener"
	"github.com/lesismal/fib/internal/netaddr"
	"github.com/lesismal/fib/internal/preforkenv"
	"github.com/lesismal/fib/internal/reuseportbpf"
	"github.com/lesismal/fib/log"
)

// placement is a socket AddBinding opened and the loop that is to wait on
// it: a TCP or Unix listener, or a UDP socket when udp is set.
type placement struct {
	loop   *Engine
	stream streamListener
	udp    *udpListener
}

// close closes the socket, unless it is the engine's own, shared with the
// poller it was placed on, which the engine closes itself.
func (p placement) close() {
	switch {
	case p.udp != nil:
		p.udp.closeSocket()
	case !p.stream.shared || p.loop.parent == nil:
		syscall.Close(p.stream.fd)
	}
}

func newUDPListener(fd int, b Binding, i int) *udpListener {
	return &udpListener{udpListenerPlatform: udpListenerPlatform{fd: fd}, network: b.Network, handler: b.Handler,
		filter: b.Filter, binding: i, peers: make(map[netip.AddrPort]*Connection)}
}

// openBinding opens the sockets of b, the i-th binding, and has the loops
// wait on them, each where open would have placed it had New been given
// b: a TCP or Unix listener on the engine's loop, or with pollers that
// listen, on every poller, which waits on the engine's socket or, with
// SO_REUSEPORT spreading connections, on one of its own beside it; a UDP
// socket on the loop that reads the engine's UDP sockets, and beside it a
// socket for each other poller where they each read one. It opens every
// socket before any loop waits on one, and on failure closes whatever it
// opened.
func (e *Engine) openBinding(b Binding, i int) error {
	udp := netaddr.IsUDP(b.Network)
	opts := listenOptions(e.bindConfig, b.Network, b.MultipathTCP && !udp)
	// held are the engine's own sockets where it has no loop to place them
	// on: those its pollers share, or that hold an address for them.
	var held []streamListener
	var placed []placement
	// groups holds, for each spread TCP address, the pollers' listening
	// sockets that share it, so a reuseport selector can round-robin them
	// once the binding is up; see Config.BalanceReusePort.
	var groups [][]int
	fail := func(err error) error {
		for _, l := range held {
			syscall.Close(l.fd)
		}
		for _, p := range placed {
			p.close()
		}
		e.removeUnixPathsOf(i)
		return err
	}
	for _, addr := range b.Addrs {
		spread := pollersListen(e.bindConfig, b.Network)
		if udp {
			fd, err := listener.CreateUDP(opts, addr)
			if err != nil {
				return fail(err)
			}
			owner := e
			if !e.udpOwn() {
				owner = e.pollers[0]
			}
			placed = append(placed, placement{loop: owner, udp: newUDPListener(fd, b, i)})
			if spread {
				for _, p := range e.pollers[1:] {
					like, err := listener.CreateUDPLike(opts, fd)
					if err != nil {
						return fail(err)
					}
					placed = append(placed, placement{loop: p, udp: newUDPListener(like, b, i)})
				}
			}
			continue
		}
		fd, err := listener.Create(opts, addr, !spread, spread)
		if err != nil {
			return fail(err)
		}
		l := streamListener{fd: fd, network: b.Network, unix: netaddr.IsUnix(b.Network), spread: spread,
			shared: e.noLoop && !spread, mptcp: opts.MultipathTCP, handler: b.Handler, filter: b.Filter, binding: i}
		e.noteUnixPath(b.Network, addr, i)
		if !e.noLoop {
			placed = append(placed, placement{loop: e, stream: l})
			if !l.unix && preforkBalancing() {
				// This process's one socket in a group the children share.
				groups = append(groups, []int{fd})
			}
			continue
		}
		held = append(held, l)
		var group []int
		for _, p := range e.pollers {
			own := l
			if spread {
				like, err := listener.CreateLike(opts, fd)
				if err != nil {
					return fail(err)
				}
				own.fd, own.spread = like, false
				group = append(group, like)
			}
			placed = append(placed, placement{loop: p, stream: own})
		}
		if spread {
			groups = append(groups, group)
		} else if l.shared && !l.unix && preforkBalancing() {
			groups = append(groups, []int{fd})
		}
	}
	if len(held) > 0 {
		e.listenMu.Lock()
		stopped := e.listenStopped
		if !stopped {
			e.listeners = append(e.listeners, held...)
		}
		e.listenMu.Unlock()
		if stopped {
			return fail(net.ErrClosed)
		}
	}
	loops := e.loops()
	for n, loop := range loops {
		var mine []placement
		for _, p := range placed {
			if p.loop == loop {
				mine = append(mine, p)
			}
		}
		if len(mine) == 0 {
			continue
		}
		var attachErr error
		err := loop.onLoop(func() { attachErr = loop.attachSockets(mine) })
		if err == nil {
			err = attachErr
		}
		if err == nil {
			continue
		}
		// The loops that never took theirs leave them here to close. The
		// others hold theirs, or will once their queue drains, and give
		// them up as the binding is closed, or as the engine is.
		if err == errLoopClosed {
			n--
		}
		for _, later := range loops[n+1:] {
			for _, p := range placed {
				if p.loop == later {
					p.close()
				}
			}
		}
		_, _ = e.closeBinding(i, false)
		return err
	}
	e.balanceGroups(i, groups)
	return nil
}

// balanceGroups attaches an eBPF round-robin selector to each listening group
// of the i-th binding that more than one poller shares, when
// Config.BalanceReusePort asked. A platform or kernel that cannot, or a
// process without CAP_BPF, keeps the kernel's hash, logged once, rather than
// failing to listen.
func (e *Engine) balanceGroups(i int, groups [][]int) {
	if !e.bindConfig.BalanceReusePort {
		return
	}
	for _, group := range groups {
		e.attachBalancer(i, group)
	}
}

// attachBalancer round-robins one listening group. In a prefork child it
// shares one selector across the children, which it has the master make or
// hand over, registering this child's sockets in the whole group by their
// place in it; otherwise it balances this engine's own pollers, which needs
// at least two. A group it cannot balance keeps the kernel's hash, logged
// once.
func (e *Engine) attachBalancer(binding int, group []int) {
	if len(group) == 0 {
		return
	}
	var (
		b   *reusePortBalancer
		err error
	)
	if conn, child, children, ok := preforkBalance(); ok {
		if attachBalancerHook != nil {
			attachBalancerHook(group)
		}
		k := len(group)
		b, err = reuseportbpf.JoinGroup(conn, addrKey(group[0]), children*k, (child-1)*k, group)
	} else {
		if len(group) < 2 {
			return
		}
		if attachBalancerHook != nil {
			attachBalancerHook(group)
		}
		b, err = reuseportbpf.Balance(group)
	}
	if err != nil {
		e.logBalanceFallback(err)
		return
	}
	e.listenMu.Lock()
	e.balancers = append(e.balancers, bindingBalancer{binding: binding, b: b})
	e.listenMu.Unlock()
}

// attachBalancerHook, when a test sets it, hears every group attachBalancer
// tries a selector on, whether or not the selector then attaches. It is nil
// in normal operation.
var attachBalancerHook func(group []int)

// preforkBalancing reports whether this process is a prefork child handed a
// socket to its master's selector broker: there a group spans the
// children, and a process adds its share to it however few sockets that is,
// one where its engine listens on its own loop or has a single poller.
func preforkBalancing() bool {
	_, _, _, ok := preforkBalance()
	return ok
}

// preforkBalance reports this child's end of the socket pair to its master's
// selector broker and its place among the prefork children, when it is one
// and was handed a pair; see Config.BalanceReusePort and package prefork.
func preforkBalance() (conn, child, children int, ok bool) {
	conn, err := strconv.Atoi(preforkenv.Get(reuseportbpf.BrokerEnv))
	if err != nil || conn < 0 {
		return -1, 0, 0, false
	}
	child, _ = strconv.Atoi(preforkenv.Get(preforkChildEnv))
	children, _ = strconv.Atoi(preforkenv.Get(preforkChildrenEnv))
	if child < 1 || children < 2 {
		return -1, 0, 0, false
	}
	return conn, child, children, true
}

// addrKey is a key for the address fd is bound to, the same in every child,
// so that the master makes one selector per shared address. It keeps to
// characters a file name may hold, with no dots.
func addrKey(fd int) string {
	sa, err := syscall.Getsockname(fd)
	if err != nil {
		return "addr"
	}
	switch a := sa.(type) {
	case *syscall.SockaddrInet4:
		return fmt.Sprintf("%d-%d-%d-%d_%d", a.Addr[0], a.Addr[1], a.Addr[2], a.Addr[3], a.Port)
	case *syscall.SockaddrInet6:
		return fmt.Sprintf("v6_%x_%d", a.Addr, a.Port)
	}
	return "addr"
}

// balanceInitialGroups attaches a selector to the reuseport groups of the
// listeners New was given, which open creates one per spread address in every
// poller, in the same order, so the group of an address runs down a column:
// the j-th per-poller socket of every poller shares it. In a prefork child a
// group spans the children, so a single poller's sockets, or those the
// engine's own loop listens on, or the one its pollers share, are this
// process's share of their groups, one socket each. AddBinding's groups go
// through balanceGroups instead.
func (e *Engine) balanceInitialGroups() {
	if !e.bindConfig.BalanceReusePort {
		return
	}
	prefork := preforkBalancing()
	if len(e.pollers) < 2 && !prefork {
		// Within one process a selector needs two sockets to choose between.
		return
	}
	var groups [][]int
	var bindings []int
	if prefork {
		for _, l := range e.listeners {
			// The engine's own listening sockets: on its loop, or the one its
			// pollers all wait on. A spread one only holds the address while
			// the pollers' sockets beside it listen.
			if !l.unix && !l.spread && (l.shared || !e.noLoop) {
				groups = append(groups, []int{l.fd})
				bindings = append(bindings, l.binding)
			}
		}
	}
	// The pollers' own sockets, a column per address.
	var cols [][]int
	for pi, p := range e.pollers {
		col := 0
		for _, l := range p.listeners {
			if l.unix || l.shared {
				// A Unix socket, or the one socket a loopless engine's pollers
				// all share, is not a per-poller reuseport group.
				continue
			}
			if pi == 0 {
				cols = append(cols, []int{l.fd})
				bindings = append(bindings, l.binding)
			} else if col < len(cols) {
				cols[col] = append(cols[col], l.fd)
			}
			col++
		}
	}
	groups = append(groups, cols...)
	for i, g := range groups {
		e.attachBalancer(bindings[i], g)
	}
}

// logBalanceFallback says that an address kept the kernel's hash because its
// selector could not be attached: at warning when the platform, kernel or
// capabilities simply do not allow it, and at error for anything else.
func (e *Engine) logBalanceFallback(err error) {
	if errors.Is(err, errReusePortBalanceUnsupported) {
		log.Warn("fib: BalanceReusePort could not attach a reuseport selector; keeping the kernel's hash",
			"engine", e.name, "error", err)
	} else {
		log.Error("fib: BalanceReusePort failed to attach a reuseport selector; keeping the kernel's hash",
			"engine", e.name, "error", err)
	}
}

// closeBalancers closes the reuseport selectors of binding i, or of every
// binding when i is negative, and drops them.
func (e *Engine) closeBalancers(i int) {
	e.listenMu.Lock()
	kept := e.balancers[:0]
	var closing []*reusePortBalancer
	for _, bb := range e.balancers {
		if i < 0 || bb.binding == i {
			closing = append(closing, bb.b)
			continue
		}
		kept = append(kept, bb)
	}
	clear(e.balancers[len(kept):])
	e.balancers = kept
	e.listenMu.Unlock()
	for _, b := range closing {
		_ = b.Close()
	}
}

// attachSockets puts sockets AddBinding opened on the loop's lists, and has
// the loop wait on them. A loop whose listeners have stopped takes none, and
// closes them. A socket the loop failed to wait on stays on its list, for
// closeBinding to take off. Callers run on the event loop.
func (e *Engine) attachSockets(sockets []placement) error {
	e.listenMu.Lock()
	if e.listenStopped {
		e.listenMu.Unlock()
		for _, p := range sockets {
			p.close()
		}
		return net.ErrClosed
	}
	for _, p := range sockets {
		if p.udp != nil {
			e.udpListeners = append(e.udpListeners, p.udp)
		} else {
			e.listeners = append(e.listeners, p.stream)
		}
	}
	e.listenMu.Unlock()
	for _, p := range sockets {
		var err error
		if p.udp != nil {
			err = e.watchUDP(p.udp.fd)
		} else {
			err = e.watchListener(p.stream)
		}
		if err != nil {
			return err
		}
	}
	e.startUDPSweeper()
	return nil
}

// closeBinding takes the i-th binding's sockets off every loop, the pollers
// before the engine's own sockets they share, and closes them. With keepUDP,
// its UDP sockets stay, open no connection for a peer they do not know, and
// go on serving the ones they do; without it they close, and so do those
// peers. It reports whether the engine had any socket of the binding left,
// and net.ErrClosed if the engine stopped before every loop let its sockets
// go, which leaves those to Close.
func (e *Engine) closeBinding(i int, keepUDP bool) (bool, error) {
	e.closeBalancers(i)
	found := false
	var err error
	for _, loop := range e.loops() {
		var had bool
		if runErr := loop.onLoop(func() { had = loop.detachBinding(i, keepUDP) }); runErr != nil {
			err = runErr
			continue
		}
		found = found || had
	}
	if e.noLoop {
		e.listenMu.Lock()
		var held []streamListener
		if err == nil && !e.listenReleased {
			held = e.dropListenersLocked(i)
		} else {
			// A poller may still wait on them, or Close has taken them, so
			// they stay for Close.
			for _, l := range e.listeners {
				found = found || l.binding == i
			}
		}
		e.listenMu.Unlock()
		for _, l := range held {
			syscall.Close(l.fd)
		}
		found = found || len(held) > 0
	}
	if err == nil {
		e.removeUnixPathsOf(i)
	}
	return found, err
}

// detachBinding takes the loop's sockets of the i-th binding off its lists
// and stops waiting on them, as closeBinding describes, and reports whether
// it had any. Callers run on the event loop.
func (e *Engine) detachBinding(i int, keepUDP bool) bool {
	e.listenMu.Lock()
	streams := e.dropListenersLocked(i)
	found := len(streams) > 0
	var udps []*udpListener
	kept := e.udpListeners[:0]
	for _, l := range e.udpListeners {
		if l.binding == i {
			found = true
			if !keepUDP {
				udps = append(udps, l)
				continue
			}
			l.draining = true
		}
		kept = append(kept, l)
	}
	clear(e.udpListeners[len(kept):])
	e.udpListeners = kept
	e.listenMu.Unlock()
	for _, l := range streams {
		// The loop waits on what is on its lists, which a poller's socket
		// that only holds an address never is.
		e.unwatch(l.fd)
		if !l.shared || e.parent == nil {
			syscall.Close(l.fd)
		}
	}
	for _, l := range udps {
		e.unwatch(l.fd)
		// The peers send from the socket, so none outlives it.
		for _, c := range l.peers {
			e.closeConnection(c, net.ErrClosed, true)
		}
		l.closeSocket()
	}
	return found
}

// dropListenersLocked takes the i-th binding's TCP and Unix listeners off
// the engine's list, with the addresses stopListening kept for them, and
// returns them. Callers hold listenMu.
func (e *Engine) dropListenersLocked(i int) []streamListener {
	var dropped []streamListener
	tracked := e.listenStopped && len(e.listenAddrs) == len(e.listeners)
	kept := e.listeners[:0]
	keptAddrs := e.listenAddrs[:0]
	for k, l := range e.listeners {
		if l.binding == i {
			dropped = append(dropped, l)
			continue
		}
		kept = append(kept, l)
		if tracked {
			keptAddrs = append(keptAddrs, e.listenAddrs[k])
		}
	}
	clear(e.listeners[len(kept):])
	e.listeners = kept
	if tracked {
		clear(e.listenAddrs[len(keptAddrs):])
		e.listenAddrs = keptAddrs
	}
	return dropped
}

// closeBindingConnections closes what is left of the i-th binding's
// connections, and its UDP sockets' peers, as ShutdownBinding does once its
// ctx is done.
func (e *Engine) closeBindingConnections(i int) {
	for _, loop := range e.loops() {
		_ = loop.onLoop(func() { loop.closeConnectionsOf(i) })
	}
}

// closeConnectionsOf closes the loop's connections of the i-th binding, and
// its peers on that binding's UDP sockets. Callers run on the event loop.
func (e *Engine) closeConnectionsOf(i int) {
	for _, entries := range e.connections {
		for _, c := range entries {
			if c != nil && !c.dialed && c.inBinding(i) {
				e.closeConnection(c, net.ErrClosed, true)
			}
		}
	}
	for _, l := range e.udpListeners {
		if l.binding != i {
			continue
		}
		for _, c := range l.peers {
			e.closeConnection(c, net.ErrClosed, true)
		}
	}
}
