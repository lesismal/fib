//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	fibhttp "github.com/lesismal/fib/http"
)

// flakyLS is a LockSystem kept "elsewhere": a MemLS that answers
// ErrLockSystemUnavailable while down is set, and records whether any call
// was made off the pool when pool is set.
type flakyLS struct {
	*MemLS
	down    atomic.Bool
	pool    *testPool
	offPool atomic.Int64
}

var errStoreDown = errors.New("store unreachable")

const exclusive = `<D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`

func (f *flakyLS) check() error {
	if f.pool != nil && !f.pool.onWorker() {
		f.offPool.Add(1)
	}
	if f.down.Load() {
		return errors.Join(ErrLockSystemUnavailable, errStoreDown)
	}
	return nil
}

func (f *flakyLS) Create(now time.Time, d LockDetails) (string, error) {
	if err := f.check(); err != nil {
		return "", err
	}
	return f.MemLS.Create(now, d)
}

func (f *flakyLS) Refresh(now time.Time, token string, d time.Duration) (Lock, error) {
	if err := f.check(); err != nil {
		return Lock{}, err
	}
	return f.MemLS.Refresh(now, token, d)
}

func (f *flakyLS) Unlock(now time.Time, token string) error {
	if err := f.check(); err != nil {
		return err
	}
	return f.MemLS.Unlock(now, token)
}

func (f *flakyLS) Get(now time.Time, token string) (Lock, error) {
	if err := f.check(); err != nil {
		return Lock{}, err
	}
	return f.MemLS.Get(now, token)
}

func (f *flakyLS) Lookup(now time.Time, name string, deep bool) []Lock {
	panic("Lookup called on a LookupErrer")
}

func (f *flakyLS) LookupErr(now time.Time, name string, deep bool) ([]Lock, error) {
	if err := f.check(); err != nil {
		// Not wrapped: the Handler takes any error for unavailable.
		return nil, errStoreDown
	}
	return f.MemLS.Lookup(now, name, deep), nil
}

// TestLockSystemUnavailable checks that a request whose LockSystem cannot be
// asked is answered 503 with Retry-After, every change and LOCK, UNLOCK and
// a refresh among them, rather than served as under no lock; that a
// PROPFIND is still served; and that all goes on once it answers again.
// With Offload, every call to the LockSystem, UNLOCK's too, is made on the
// pool.
func TestLockSystemUnavailable(t *testing.T) {
	ls := &flakyLS{MemLS: NewMemLS()}
	h := &Handler{FileSystem: NewMemFS(), LockSystem: ls, Principal: func(*fibhttp.Context) string { return "u" }}
	if testOffload {
		ls.pool = newTestPool(t, 4)
		h.Offload = ls.pool.offload
	}
	c := newClient(t, serve(t, h, fibhttp.DefaultConfig()), false)
	c.expect(201, "PUT", "/f", nil, "one")
	resp, _ := c.expect(200, "LOCK", "/f", nil, exclusive)
	token := strings.Trim(resp.Header.Get("Lock-Token"), "<>")
	ifh := map[string]string{"If": "(<" + token + ">)"}

	ls.down.Store(true)
	down := []struct {
		method, target string
		header         map[string]string
		body           string
	}{
		{"PUT", "/f", ifh, "two"},
		{"PUT", "/g", nil, "new"},
		{"DELETE", "/f", ifh, ""},
		{"MKCOL", "/d", nil, ""},
		{"PROPPATCH", "/f", ifh, `<?xml version="1.0"?><D:propertyupdate xmlns:D="DAV:"><D:set><D:prop><x xmlns="urn:x">1</x></D:prop></D:set></D:propertyupdate>`},
		{"MOVE", "/f", map[string]string{"If": "(<" + token + ">)", "Destination": "/m"}, ""},
		{"LOCK", "/h", nil, exclusive},
		{"LOCK", "/f", ifh, ""},
		{"UNLOCK", "/f", map[string]string{"Lock-Token": "<" + token + ">"}, ""},
	}
	for _, d := range down {
		resp, _ := c.expect(503, d.method, d.target, d.header, d.body)
		if resp.Header.Get("Retry-After") == "" {
			t.Errorf("%s %s: no Retry-After", d.method, d.target)
		}
	}
	c.expect(200, "GET", "/f", nil, "")
	if body := c.expectProp("/f", "<D:lockdiscovery/>"); strings.Contains(body, token) {
		t.Fatalf("lockdiscovery while down: %s", body)
	}

	ls.down.Store(false)
	c.expect(423, "PUT", "/f", nil, "three")
	c.expect(204, "PUT", "/f", ifh, "two")
	if body := c.expectProp("/f", "<D:lockdiscovery/>"); !strings.Contains(body, token) {
		t.Fatalf("lockdiscovery: %s", body)
	}
	c.expect(204, "UNLOCK", "/f", map[string]string{"Lock-Token": "<" + token + ">"}, "")
	c.expect(204, "PUT", "/f", nil, "four")
	if n := ls.offPool.Load(); n != 0 {
		t.Fatalf("%d LockSystem calls made off the pool", n)
	}
}
