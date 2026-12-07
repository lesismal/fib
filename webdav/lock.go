//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"container/heap"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

var (
	// ErrLocked is a lock that cannot be granted because another one holds
	// the resource.
	ErrLocked = errors.New("webdav: locked")
	// ErrNoSuchLock is a lock token that names no live lock.
	ErrNoSuchLock = errors.New("webdav: no such lock")
	// ErrTooManyLocks is a lock that cannot be granted because the
	// LockSystem holds as many as it may; the Handler answers it with 503
	// Service Unavailable.
	ErrTooManyLocks = errors.New("webdav: too many locks")
	// ErrLockSystemUnavailable is a LockSystem that cannot answer now, one
	// kept on another server that cannot be reached; the Handler answers
	// it with 503 Service Unavailable. A LockSystem wraps it in the errors
	// it returns for that.
	ErrLockSystemUnavailable = errors.New("webdav: lock system unavailable")
)

// LockDetails describes a write lock.
type LockDetails struct {
	// Root is the name of the locked resource.
	Root string
	// Duration is how long the lock lasts unless refreshed; a negative one
	// lasts until it is unlocked ("Infinite").
	Duration time.Duration
	// OwnerXML is the lock's DAV:owner, the XML inside it as the client sent
	// it, every element declaring its own namespace.
	OwnerXML string
	// ZeroDepth locks Root alone; otherwise the lock covers everything
	// below Root too, what is created there later included.
	ZeroDepth bool
	// Shared is a shared lock, which other shared locks may overlap; an
	// exclusive one overlaps no other lock.
	Shared bool
	// Principal is who took the lock, as Handler.Principal names them; ""
	// when the Handler has no Principal. A LockSystem keeps it as given.
	Principal string
}

// Lock is a live lock.
type Lock struct {
	Token string
	LockDetails
	// Expires is when the lock ends unless refreshed, zero for one that
	// does not.
	Expires time.Time
}

// LockSystem keeps the write locks of a Handler. Names are as FileSystem
// takes them. Every method is given the current time, so that a lock past
// its timeout is gone. Each method is atomic on its own; the Handler makes a
// request's lookups and the change it then makes one step by holding the
// names it touches (see Handler), so a LockSystem needs no Confirm of its
// own. A LockSystem shared between Handlers, or between servers, does not
// get that from one Handler's holds: it is then for the FileSystem and the
// LockSystem together to keep a lock from being granted mid-change.
type LockSystem interface {
	// Create grants a new lock and returns its token, or ErrLocked when it
	// would overlap a lock it may not: any lock, for an exclusive one, and
	// an exclusive lock, for a shared one.
	Create(now time.Time, details LockDetails) (token string, err error)
	// Refresh restarts the lock's timeout with duration.
	Refresh(now time.Time, token string, duration time.Duration) (Lock, error)
	// Unlock removes the lock.
	Unlock(now time.Time, token string) error
	// Lookup returns the live locks that cover name: those rooted at it and
	// those rooted above it with depth infinity. With deep, it also returns
	// the locks rooted below name.
	Lookup(now time.Time, name string, deep bool) []Lock
	// Get returns the live lock whose token is token, or ErrNoSuchLock.
	Get(now time.Time, token string) (Lock, error)
}

// LookupErrer is implemented by a LockSystem whose lookups can fail, as one
// kept on other servers does. The Handler calls LookupErr in Lookup's
// place, and answers a request whose lookup failed 503 Service Unavailable
// rather than take it for one under no lock. An error it returns counts as
// ErrLockSystemUnavailable.
type LookupErrer interface {
	LookupErr(now time.Time, name string, deep bool) ([]Lock, error)
}

// MemLS is a LockSystem held in memory. Its locks are indexed by the path of
// their roots, so finding the locks that cover a name costs the name's depth
// and a deep lookup the size of the locked part of the subtree below it,
// however many other locks there are; and expired locks leave through a heap
// ordered by expiry, so expiring costs only the locks that expire.
type MemLS struct {
	// MaxLocks bounds the live locks the MemLS holds: past it Create
	// answers ErrTooManyLocks. Zero is no limit. It is set before the
	// MemLS is first used, and changed after only with SetMaxLocks.
	MaxLocks int
	// MaxLocksPerPrincipal bounds the live locks the MemLS holds for each
	// LockDetails.Principal, the anonymous "" being one principal: past
	// it Create answers ErrTooManyLocks, so that no one principal can take
	// all of MaxLocks from the others. Zero is no limit. It is set before
	// the MemLS is first used, and changed after only with
	// SetMaxLocksPerPrincipal.
	MaxLocksPerPrincipal int

	mu      sync.Mutex
	byToken map[string]*memLock
	// held counts the live locks of each principal that holds any.
	held   map[string]int
	root   lockNode
	expiry expiryHeap
}

// memLock is a Lock in a MemLS.
type memLock struct {
	Lock
	node *lockNode
	// index is the lock's place in the expiry heap, -1 for one that does
	// not expire.
	index int
}

// lockNode is a name in the tree of lock roots: the locks rooted at it, and
// how many are rooted at it or below. A node with none is removed.
type lockNode struct {
	parent   *lockNode
	name     string
	children map[string]*lockNode
	locks    []*memLock
	count    int
}

// NewMemLS returns an empty MemLS.
func NewMemLS() *MemLS { return &MemLS{byToken: map[string]*memLock{}, held: map[string]int{}} }

// isBelow reports whether name is strictly below root.
func isBelow(name, root string) bool {
	if root == "/" {
		return name != "/"
	}
	return strings.HasPrefix(name, root+"/")
}

// covers reports whether the lock covers name.
func (l *LockDetails) covers(name string) bool {
	return name == l.Root || !l.ZeroDepth && isBelow(name, l.Root)
}

func expiry(now time.Time, d time.Duration) time.Time {
	if d < 0 {
		return time.Time{}
	}
	return now.Add(d)
}

// segments splits a name into its path elements, none for "/".
func segments(name string) []string {
	name = strings.Trim(name, "/")
	if name == "" {
		return nil
	}
	return strings.Split(name, "/")
}

// find returns the node of name, or nil when no lock is rooted at it or
// below; with visit, it calls visit on each node above name on the way.
func (m *MemLS) find(name string, visit func(*lockNode)) *lockNode {
	n := &m.root
	for _, s := range segments(name) {
		if visit != nil {
			visit(n)
		}
		if n = n.children[s]; n == nil {
			return nil
		}
	}
	return n
}

// covering appends the locks that cover name: rooted at it, or above it with
// depth infinity. With deep, it appends those rooted below it as well.
func (m *MemLS) covering(found []*memLock, name string, deep bool) []*memLock {
	n := m.find(name, func(a *lockNode) {
		for _, l := range a.locks {
			if !l.ZeroDepth {
				found = append(found, l)
			}
		}
	})
	if n == nil {
		return found
	}
	found = append(found, n.locks...)
	if deep {
		found = below(found, n)
	}
	return found
}

// below appends the locks rooted strictly below n.
func below(found []*memLock, n *lockNode) []*memLock {
	for _, child := range n.children {
		found = append(found, child.locks...)
		if child.count > len(child.locks) {
			found = below(found, child)
		}
	}
	return found
}

func (m *MemLS) add(l *memLock) {
	n := &m.root
	n.count++
	for _, s := range segments(l.Root) {
		child := n.children[s]
		if child == nil {
			if n.children == nil {
				n.children = map[string]*lockNode{}
			}
			child = &lockNode{parent: n, name: s}
			n.children[s] = child
		}
		n = child
		n.count++
	}
	n.locks = append(n.locks, l)
	l.node = n
	m.byToken[l.Token] = l
	if m.held == nil {
		m.held = map[string]int{}
	}
	m.held[l.Principal]++
	l.index = -1
	if !l.Expires.IsZero() {
		heap.Push(&m.expiry, l)
	}
}

func (m *MemLS) remove(l *memLock) {
	delete(m.byToken, l.Token)
	if m.held[l.Principal]--; m.held[l.Principal] <= 0 {
		delete(m.held, l.Principal)
	}
	if l.index >= 0 {
		heap.Remove(&m.expiry, l.index)
	}
	n := l.node
	for i, x := range n.locks {
		if x == l {
			last := len(n.locks) - 1
			n.locks[i] = n.locks[last]
			n.locks[last] = nil
			n.locks = n.locks[:last]
			break
		}
	}
	for ; n != nil; n = n.parent {
		n.count--
		if n.count == 0 && n.parent != nil {
			delete(n.parent.children, n.name)
		}
	}
	l.node = nil
}

// expire drops the locks past their time; called with mu held.
func (m *MemLS) expire(now time.Time) {
	for len(m.expiry) > 0 && !now.Before(m.expiry[0].Expires) {
		m.remove(m.expiry[0])
	}
}

// SetMaxLocks changes MaxLocks of a MemLS in use. Locks already held past a
// lower bound stay; only new ones are refused until they go.
func (m *MemLS) SetMaxLocks(n int) {
	m.mu.Lock()
	m.MaxLocks = n
	m.mu.Unlock()
}

// SetMaxLocksPerPrincipal changes MaxLocksPerPrincipal of a MemLS in use.
// Locks already held past a lower bound stay; only new ones are refused
// until they go.
func (m *MemLS) SetMaxLocksPerPrincipal(n int) {
	m.mu.Lock()
	m.MaxLocksPerPrincipal = n
	m.mu.Unlock()
}

// Len returns how many live locks the MemLS holds.
func (m *MemLS) Len(now time.Time) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expire(now)
	return len(m.byToken)
}

func (m *MemLS) Create(now time.Time, details LockDetails) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expire(now)
	for _, l := range m.covering(nil, details.Root, !details.ZeroDepth) {
		if !l.Shared || !details.Shared {
			return "", ErrLocked
		}
	}
	if m.MaxLocks > 0 && len(m.byToken) >= m.MaxLocks {
		return "", ErrTooManyLocks
	}
	if m.MaxLocksPerPrincipal > 0 && m.held[details.Principal] >= m.MaxLocksPerPrincipal {
		return "", ErrTooManyLocks
	}
	token := newToken()
	m.add(&memLock{Lock: Lock{Token: token, LockDetails: details, Expires: expiry(now, details.Duration)}})
	return token, nil
}

func (m *MemLS) Refresh(now time.Time, token string, duration time.Duration) (Lock, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expire(now)
	l := m.byToken[token]
	if l == nil {
		return Lock{}, ErrNoSuchLock
	}
	l.Duration = duration
	l.Expires = expiry(now, duration)
	switch {
	case l.Expires.IsZero() && l.index >= 0:
		heap.Remove(&m.expiry, l.index)
	case !l.Expires.IsZero() && l.index < 0:
		heap.Push(&m.expiry, l)
	case l.index >= 0:
		heap.Fix(&m.expiry, l.index)
	}
	return l.Lock, nil
}

func (m *MemLS) Unlock(now time.Time, token string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expire(now)
	l := m.byToken[token]
	if l == nil {
		return ErrNoSuchLock
	}
	m.remove(l)
	return nil
}

func (m *MemLS) Lookup(now time.Time, name string, deep bool) []Lock {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expire(now)
	found := m.covering(nil, name, deep)
	if len(found) == 0 {
		return nil
	}
	locks := make([]Lock, len(found))
	for i, l := range found {
		locks[i] = l.Lock
	}
	return locks
}

func (m *MemLS) Get(now time.Time, token string) (Lock, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expire(now)
	l := m.byToken[token]
	if l == nil {
		return Lock{}, ErrNoSuchLock
	}
	return l.Lock, nil
}

// expiryHeap orders the locks that expire by when they do.
type expiryHeap []*memLock

func (h expiryHeap) Len() int           { return len(h) }
func (h expiryHeap) Less(i, j int) bool { return h[i].Expires.Before(h[j].Expires) }
func (h expiryHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *expiryHeap) Push(x any) {
	l := x.(*memLock)
	l.index = len(*h)
	*h = append(*h, l)
}

func (h *expiryHeap) Pop() any {
	old := *h
	l := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	l.index = -1
	return l
}

// newToken returns a fresh lock token, a urn:uuid URI (RFC 4918, 6.5).
// crypto/rand.Read never returns an error: it crashes the program when the
// system's source fails.
func newToken() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("urn:uuid:%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
