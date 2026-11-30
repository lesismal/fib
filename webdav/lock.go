//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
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
// its timeout is gone.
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
}

// MemLS is a LockSystem held in memory.
type MemLS struct {
	mu    sync.Mutex
	locks map[string]*Lock
}

// NewMemLS returns an empty MemLS.
func NewMemLS() *MemLS { return &MemLS{locks: map[string]*Lock{}} }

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

// expire drops the locks past their time; called with mu held.
func (m *MemLS) expire(now time.Time) {
	for token, l := range m.locks {
		if !l.Expires.IsZero() && !now.Before(l.Expires) {
			delete(m.locks, token)
		}
	}
}

func expiry(now time.Time, d time.Duration) time.Time {
	if d < 0 {
		return time.Time{}
	}
	return now.Add(d)
}

func (m *MemLS) Create(now time.Time, details LockDetails) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expire(now)
	for _, l := range m.locks {
		if !l.covers(details.Root) && !details.covers(l.Root) {
			continue
		}
		if !l.Shared || !details.Shared {
			return "", ErrLocked
		}
	}
	token, err := newToken()
	if err != nil {
		return "", err
	}
	m.locks[token] = &Lock{Token: token, LockDetails: details, Expires: expiry(now, details.Duration)}
	return token, nil
}

func (m *MemLS) Refresh(now time.Time, token string, duration time.Duration) (Lock, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expire(now)
	l := m.locks[token]
	if l == nil {
		return Lock{}, ErrNoSuchLock
	}
	l.Duration = duration
	l.Expires = expiry(now, duration)
	return *l, nil
}

func (m *MemLS) Unlock(now time.Time, token string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expire(now)
	if m.locks[token] == nil {
		return ErrNoSuchLock
	}
	delete(m.locks, token)
	return nil
}

func (m *MemLS) Lookup(now time.Time, name string, deep bool) []Lock {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expire(now)
	var found []Lock
	for _, l := range m.locks {
		if l.covers(name) || deep && isBelow(l.Root, name) {
			found = append(found, *l)
		}
	}
	return found
}

// newToken returns a fresh lock token, a urn:uuid URI (RFC 4918, 6.5).
func newToken() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("urn:uuid:%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}
