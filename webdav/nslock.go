//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"sync"

	stdhttp "net/http"

	fibhttp "github.com/lesismal/fib/http"
)

// The namespace lock makes a request's lock check and the change it makes
// one step: a method that changes the tree takes it on the names it touches
// before it evaluates the If header and confirms the write locks, and holds
// it until it has answered, so that no LOCK can be granted, and no other
// change made, on those names in between. It is not the LockSystem's write
// locks, which clients take and see; it lives only in the Handler, for the
// length of one request.
//
// A hold is on a name, and with deep on everything below it too. It is
// exclusive, for a request that changes the name (its content, its
// properties or, deep, its subtree), or shared, for one that only needs the
// name's lock state and existence to stay as they are: the parent a member
// is added to or removed from, the source of a COPY, the resource a LOCK is
// granted on. Two holds conflict when their names overlap, one being the
// other or, for a deep one, below it, and either is exclusive. Reads (GET,
// HEAD, PROPFIND, OPTIONS) take none, so they never wait for a write; what
// they see is the FileSystem's to keep consistent.
//
// A request takes all of its holds at once or none of them, so no request
// holds some while it waits for the rest and no order between them can
// deadlock. One that cannot take them waits in a queue, in order, and a
// request arriving later that conflicts with one waiting queues behind it, so
// that a stream of shared holds cannot starve an exclusive one. A waiting
// request holds no goroutine: the handler returns with the request retained,
// and it goes on, on a goroutine of its own, once its holds are taken. The
// table is indexed by name, so taking holds costs the depth of the names,
// whatever else is held, and the mutex guarding it is never held across
// FileSystem calls.

// nsHold is one name a request holds.
type nsHold struct {
	name      string
	deep      bool
	exclusive bool
}

// overlaps reports whether a and b conflict.
func (a nsHold) overlaps(b nsHold) bool {
	if !a.exclusive && !b.exclusive {
		return false
	}
	return a.name == b.name || a.deep && isBelow(b.name, a.name) || b.deep && isBelow(a.name, b.name)
}

// nsNode counts the holds on one name: those rooted at it, shared or
// exclusive, depth 0 or deep, and those on names strictly below it.
type nsNode struct {
	shared, exclusive         int
	deepShared, deepExclusive int
	belowShared, belowExcl    int
}

func (n *nsNode) empty() bool { return *n == nsNode{} }

type nsWaiter struct {
	holds []nsHold
	// granted runs, on a goroutine of its own, once holds are taken.
	granted func()
}

type nsLock struct {
	mu      sync.Mutex
	nodes   map[string]*nsNode
	waiters []*nsWaiter
}

// free reports whether h conflicts with no hold taken; called with mu held.
func (n *nsLock) free(h nsHold) bool {
	for p := h.name; p != "/"; {
		p = parentName(p)
		if a := n.nodes[p]; a != nil && (a.deepExclusive > 0 || h.exclusive && a.deepShared > 0) {
			return false
		}
	}
	node := n.nodes[h.name]
	if node == nil {
		return true
	}
	if node.exclusive+node.deepExclusive > 0 || h.exclusive && node.shared+node.deepShared > 0 {
		return false
	}
	return !h.deep || node.belowExcl == 0 && (!h.exclusive || node.belowShared == 0)
}

func (n *nsLock) allFree(holds []nsHold) bool {
	for _, h := range holds {
		if !n.free(h) {
			return false
		}
	}
	return true
}

// count adds delta holds h to the table; called with mu held.
func (n *nsLock) count(h nsHold, delta int) {
	node := n.node(h.name)
	switch {
	case h.deep && h.exclusive:
		node.deepExclusive += delta
	case h.deep:
		node.deepShared += delta
	case h.exclusive:
		node.exclusive += delta
	default:
		node.shared += delta
	}
	n.prune(h.name, node)
	for p := h.name; p != "/"; {
		p = parentName(p)
		a := n.node(p)
		if h.exclusive {
			a.belowExcl += delta
		} else {
			a.belowShared += delta
		}
		n.prune(p, a)
	}
}

func (n *nsLock) node(name string) *nsNode {
	if n.nodes == nil {
		n.nodes = map[string]*nsNode{}
	}
	node := n.nodes[name]
	if node == nil {
		node = &nsNode{}
		n.nodes[name] = node
	}
	return node
}

func (n *nsLock) prune(name string, node *nsNode) {
	if node.empty() {
		delete(n.nodes, name)
	}
}

// conflicts reports whether any of holds overlaps any of the waiters'.
func conflicts(holds []nsHold, waiters []*nsWaiter) bool {
	for _, w := range waiters {
		for _, a := range w.holds {
			for _, b := range holds {
				if a.overlaps(b) {
					return true
				}
			}
		}
	}
	return false
}

// lock takes holds and returns true, or, when it cannot take them now,
// queues them and returns false. queue is then called, with mu held, for the
// func to run once they are taken, on a goroutine of its own.
func (n *nsLock) lock(holds []nsHold, queue func() func()) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.allFree(holds) && !conflicts(holds, n.waiters) {
		for _, h := range holds {
			n.count(h, 1)
		}
		return true
	}
	n.waiters = append(n.waiters, &nsWaiter{holds: holds, granted: queue()})
	return false
}

// unlock gives holds back and starts the waiters that can go on now: each
// whose holds are free and overlap no waiter queued before it.
func (n *nsLock) unlock(holds []nsHold) {
	n.mu.Lock()
	for _, h := range holds {
		n.count(h, -1)
	}
	var start []func()
	kept := n.waiters[:0]
	for _, w := range n.waiters {
		if n.allFree(w.holds) && !conflicts(w.holds, kept) {
			for _, h := range w.holds {
				n.count(h, 1)
			}
			start = append(start, w.granted)
			continue
		}
		kept = append(kept, w)
	}
	for i := len(kept); i < len(n.waiters); i++ {
		n.waiters[i] = nil
	}
	n.waiters = kept
	n.mu.Unlock()
	for _, fn := range start {
		go fn()
	}
}

// withNamespace runs fn once the request holds holds: through run (on
// Offload, when the Handler has one) when it can take them at once, or once
// it has taken them, the request retained while it waits. onWork says the
// caller already runs where FileSystem work runs, so fn runs on its
// goroutine when the holds are free. fn is given the func that gives them
// back, which it calls, once, when the request has answered; one whose
// request has gone by the time its holds are taken is not run, and gives
// them back at once, as does one that Offload refuses.
func (h *Handler) withNamespace(c *fibhttp.Context, holds []nsHold, onWork bool, fn func(release func())) {
	ns := &h.ns
	var once sync.Once
	release := func() { once.Do(func() { ns.unlock(holds) }) }
	granted := func() {
		if c.Err() != nil {
			release()
			return
		}
		fn(release)
	}
	if ns.lock(holds, func() func() {
		return c.Async(func() { h.run(c, granted, release) })
	}) {
		if onWork {
			fn(release)
			return
		}
		h.run(c, func() { fn(release) }, release)
	}
}

// untilAnswered calls release once the request has answered or ended, and
// reports whether it left that to the response: a request whose body
// streams is answered once its last piece has come, after the handler
// returns, so its holds are given back as the response's header is settled,
// or as the request ends without one. For any other, it reports false, and
// the caller gives them back as it returns.
func untilAnswered(c *fibhttp.Context, release func()) bool {
	if c.RequestBody() == nil {
		return false
	}
	c.OnHeader(func(int, stdhttp.Header) { release() })
	c.OnCancel(func(error) { release() })
	return true
}
