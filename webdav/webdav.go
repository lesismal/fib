//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

// Package webdav serves WebDAV (RFC 4918) on fib's HTTP server: classes 1
// and 2, so OPTIONS, GET, HEAD, PUT, DELETE, MKCOL, COPY, MOVE, PROPFIND,
// PROPPATCH, LOCK and UNLOCK, over HTTP/1, HTTP/2 and HTTP/3 alike.
//
// A Handler serves a FileSystem: Dir, a directory on the local disk that no
// request can reach outside of, or MemFS, a tree in memory. Write locks are
// kept by a LockSystem, MemLS by default.
//
//	dir, err := webdav.NewDir("/srv/dav")
//	...
//	router.Mount("/dav", &webdav.Handler{Prefix: "/dav", FileSystem: dir})
//
// Uploads larger than the server's Config.MaxBodyBytes need
// Config.StreamRequestBody, with which PUT writes the body as it arrives
// rather than holding it in memory: into a temporary file, which replaces the
// target only once the body is complete.
package webdav

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"html"
	"io"
	"mime"
	"net/url"
	"os"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	stdhttp "net/http"

	fibhttp "github.com/lesismal/fib/http"
)

const (
	// DefaultMaxLockTimeout is the longest a lock lasts without a refresh
	// when Handler.MaxLockTimeout is zero.
	DefaultMaxLockTimeout = time.Hour
	// DefaultMaxXMLBytes bounds a PROPFIND, PROPPATCH or LOCK body when
	// Handler.MaxXMLBytes is zero.
	DefaultMaxXMLBytes = 1 << 20
	// DefaultMaxPropfindResponses bounds the responses of one PROPFIND
	// when Handler.MaxPropfindResponses is zero.
	DefaultMaxPropfindResponses = 100000
	// DefaultMaxLocks bounds the locks of the MemLS a Handler makes for
	// itself when Handler.MaxLocks is zero.
	DefaultMaxLocks = 10000
	// DefaultMaxLocksPerPrincipal bounds the locks each principal may hold
	// in the MemLS a Handler makes for itself when Handler.Principal is set
	// and Handler.MaxLocksPerPrincipal is zero: a tenth of DefaultMaxLocks,
	// far more than a client holds while it writes, so that no one user can
	// take every lock from the others.
	DefaultMaxLocksPerPrincipal = DefaultMaxLocks / 10
	// DefaultMaxListing bounds the members a collection's HTML listing
	// shows when Handler.MaxListing is zero.
	DefaultMaxListing = 10000
	// DefaultMaxPutBytes bounds a PUT's body when Handler.MaxPutBytes is
	// zero: 10 GiB, more than the disk images, videos and backups WebDAV
	// clients put, so that one upload cannot fill the disk unbounded.
	DefaultMaxPutBytes = 10 << 30

	infiniteDepth = -1
)

// Handler serves WebDAV. Its fields are set before it serves its first
// request, and not changed after.
type Handler struct {
	// Prefix is the URL path the tree is served under, taken off each
	// request's path, as when the Handler is mounted under it. A request
	// outside it is answered 404 Not Found.
	Prefix string
	// FileSystem is the tree served.
	FileSystem FileSystem
	// LockSystem keeps the locks; a MemLS when nil, holding at most
	// MaxLocks. One kept on other servers implements LookupErrer and
	// wraps ErrLockSystemUnavailable in its errors when it cannot be
	// reached, which the Handler answers 503 Service Unavailable; with
	// Offload set, every call to a LockSystem given here is made in work,
	// UNLOCK's included.
	LockSystem LockSystem
	// MaxLocks bounds the locks of the MemLS the Handler makes when
	// LockSystem is nil: DefaultMaxLocks when zero, and no limit when
	// negative. A LOCK past it is answered 503 Service Unavailable. A
	// LockSystem of your own keeps its own bound, answering
	// ErrTooManyLocks.
	MaxLocks int
	// MaxLocksPerPrincipal bounds the locks each principal, as Principal
	// names them, may hold in the MemLS the Handler makes when LockSystem is
	// nil, so that one user cannot take all of MaxLocks: when zero,
	// DefaultMaxLocksPerPrincipal if Principal is set and no limit if it is
	// not, as every request is then the same anonymous principal; no limit
	// when negative. A LOCK past it is answered 503 Service Unavailable.
	MaxLocksPerPrincipal int
	// MaxLockTimeout is the longest a lock is granted for, whatever its
	// Timeout header asks: DefaultMaxLockTimeout when zero, and no limit,
	// Infinite included, when negative.
	MaxLockTimeout time.Duration
	// MaxXMLBytes bounds the XML body of PROPFIND, PROPPATCH and LOCK;
	// DefaultMaxXMLBytes when zero.
	MaxXMLBytes int64
	// AllowPropfindInfinity lets PROPFIND list a whole tree, Depth
	// infinity, which a request with no Depth header asks for too. Without
	// it such a request is refused with 403 Forbidden and the
	// propfind-finite-depth precondition (RFC 4918, 9.1), as Apache's
	// mod_dav does by default; clients then list collection by collection,
	// with Depth 1.
	AllowPropfindInfinity bool
	// MaxPropfindResponses bounds the responses, one per resource, that a
	// PROPFIND answers with: DefaultMaxPropfindResponses when zero, and no
	// limit when negative. Past it the Multi-Status ends with a response for
	// the request's URL of 507 Insufficient Storage.
	MaxPropfindResponses int
	// Logger, when set, is told of each request answered with a server
	// error, and why.
	Logger func(c *fibhttp.Context, err error)
	// Principal, when set, names who sends each request, as the
	// authentication in front of the Handler knows them; "" is anonymous.
	// A lock records the principal that took it, and its token then counts
	// as submitted only in a request from that principal (RFC 4918, 6.4):
	// from anyone else, a change to the locked resource answers 423 as if
	// the token were missing, and an UNLOCK or a refresh of the lock answers
	// 403. Unset, any request that submits a token may use it.
	Principal func(c *fibhttp.Context) string
	// Offload, when set, runs the Handler's FileSystem work off the
	// goroutine that serves the request, which on fib's server is a worker
	// that must not block. Offload calls work once: with nil on a goroutine
	// that may block on the disk, such as one of a bounded pool's, never the
	// caller's; or with an error, from anywhere, the caller's goroutine
	// included, when it cannot run it (the pool is full, or the work waited
	// past a timeout), and the request is then answered 503 Service
	// Unavailable, the error given to Logger. Offload itself must not block.
	// The request is retained until work has run.
	//
	// With Offload set, every FileSystem call a request makes runs in
	// work: PUT writes its streamed body a piece at a time, holding the body
	// (Context.HoldBody) while more than 1 MiB waits to be written, so a disk
	// slower than the client paces the client; PROPFIND writes
	// its Multi-Status with WriteNoWait and, while the client is behind,
	// gives work back and goes on, in new work, once OnWritable reports
	// room; GET sends a file with Context.SendFile when it is an *os.File
	// or wraps one (as Dir's do), and otherwise a piece at a time paced by
	// the client, the same way. Only requests refused before anything is
	// looked up, and UNLOCK when LockSystem is nil, as it then touches the
	// Handler's MemLS alone, stay on the serving goroutine.
	//
	// Unset, the work runs on the serving goroutine, as it did before
	// Offload was added.
	Offload func(work func(err error))

	// ReadOnly serves the tree without changing it: OPTIONS, GET, HEAD and
	// PROPFIND are served, and every other method, LOCK and UNLOCK too, is
	// answered 405 Method Not Allowed. OPTIONS then reports class 1 alone
	// in its DAV header, with which macOS and Windows mount the tree
	// read-only.
	ReadOnly bool
	// Hide, when set, says which member names are hidden, given one path
	// segment at a time, such as ".git": a request whose path has a hidden
	// segment is answered 404 Not Found, as for a resource not there, a
	// COPY or MOVE to one 403 Forbidden, and PROPFIND and listings leave
	// hidden members out. Hidden members still belong to their collection:
	// a DELETE, COPY or MOVE of it takes them along.
	Hide func(name string) bool
	// MaxPutBytes bounds a PUT's body: one whose Content-Length is larger
	// is answered 413 Content Too Large before anything is looked up, and
	// one streamed past it is given up, its temporary file removed and the
	// target left as it was, and answered 413 at once. Zero means
	// DefaultMaxPutBytes, 10 GiB; below zero, a body is not bounded.
	MaxPutBytes int64
	// InlineActiveContent serves the files a browser would run script in,
	// HTML, SVG and other XML, and JavaScript, as any other file. Without
	// it, GET and HEAD of such a file answer with "Content-Security-Policy:
	// sandbox", with which a browser still shows it, but in an origin of its
	// own and with no script, so that a file anyone with write access
	// uploaded cannot run as the server's origin, with the cookies and
	// credentials its visitors hold there (stored cross-site scripting).
	// Set it for a tree only trusted users write that serves pages with
	// script of their own. Every file is served with "X-Content-Type-Options:
	// nosniff" either way.
	InlineActiveContent bool
	// MaxListing bounds the members the HTML listing of a collection, its
	// answer to GET, reads and shows: DefaultMaxListing when zero, and no
	// limit when negative. Past it the listing stops reading the collection,
	// shows the members it read, sorted, and says that it left the rest out,
	// so that a collection of millions costs no more than one of
	// MaxListing. PROPFIND has its own bound, MaxPropfindResponses.
	MaxListing int
	// NoListing answers GET and HEAD of a collection 403 Forbidden, as
	// nginx's autoindex off does, rather than with an HTML list of its
	// members.
	NoListing bool
	// OnPut, when set, is called once for each PUT that got as far as its
	// temporary file, when it ends: with the target's name, how many bytes
	// of the body it took, and nil when the body replaced the target, or
	// the error it ended with: the disk's, or one saying the upload was
	// given up, its body failing (the client went), passing MaxPutBytes or
	// refused by Offload. It is called where the PUT's FileSystem work runs,
	// or on the serving goroutine, and must not block.
	OnPut func(name string, n int64, err error)

	once sync.Once
	ls   LockSystem
	// ns makes each change's lock check and the change itself one step;
	// see nslock.go.
	ns nsLock
}

func (h *Handler) locks() LockSystem {
	h.once.Do(func() {
		h.ls = h.LockSystem
		if h.ls == nil {
			ls := NewMemLS()
			switch {
			case h.MaxLocks == 0:
				ls.MaxLocks = DefaultMaxLocks
			case h.MaxLocks > 0:
				ls.MaxLocks = h.MaxLocks
			}
			switch {
			case h.MaxLocksPerPrincipal == 0 && h.Principal != nil:
				ls.MaxLocksPerPrincipal = DefaultMaxLocksPerPrincipal
			case h.MaxLocksPerPrincipal > 0:
				ls.MaxLocksPerPrincipal = h.MaxLocksPerPrincipal
			}
			h.ls = ls
		}
	})
	return h.ls
}

func (h *Handler) prefix() string {
	p := strings.TrimRight(h.Prefix, "/")
	if p != "" && p[0] != '/' {
		p = "/" + p
	}
	return p
}

// stripPrefix turns a URL path into a FileSystem name.
func (h *Handler) stripPrefix(p string) (string, bool) {
	if prefix := h.prefix(); prefix != "" {
		switch {
		case p == prefix:
			p = "/"
		case strings.HasPrefix(p, prefix+"/"):
			p = p[len(prefix):]
		default:
			return "", false
		}
	}
	return path.Clean("/" + p), true
}

// href is the escaped URL path of a FileSystem name; a collection's ends in
// a slash.
func (h *Handler) href(name string, dir bool) string {
	p := h.prefix() + name
	if dir && !strings.HasSuffix(p, "/") {
		p += "/"
	}
	return (&url.URL{Path: p}).EscapedPath()
}

// urlName turns a URL from a Destination or If header into a FileSystem
// name, false for one on another host or outside Prefix, and for a reserved
// name.
func (h *Handler) urlName(c *fibhttp.Context, raw string) (string, bool) {
	name, ok := h.urlPath(c, raw)
	return name, ok && !isReserved(name)
}

// urlPath is urlName with reserved names let through.
func (h *Handler) urlPath(c *fibhttp.Context, raw string) (string, bool) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", false
	}
	if u.Host != "" && !strings.EqualFold(u.Host, c.Request.Host) {
		return "", false
	}
	return h.stripPrefix(u.Path)
}

func (h *Handler) ServeHTTP(c *fibhttp.Context) {
	name, ok := h.stripPrefix(c.Request.URL.Path)
	if !ok {
		h.status(c, stdhttp.StatusNotFound)
		return
	}
	if h.FileSystem == nil {
		h.fail(c, errors.New("webdav: Handler has no FileSystem"))
		return
	}
	if isReserved(name) {
		h.status(c, stdhttp.StatusForbidden)
		return
	}
	if h.hidden(name) {
		h.status(c, stdhttp.StatusNotFound)
		return
	}
	if h.ReadOnly {
		switch c.Request.Method {
		case stdhttp.MethodOptions, stdhttp.MethodGet, stdhttp.MethodHead, "PROPFIND":
		default:
			_ = c.WriteResponse(fibhttp.Response{
				StatusCode: stdhttp.StatusMethodNotAllowed,
				Header:     stdhttp.Header{"Allow": {readOnlyAllowed}},
			})
			return
		}
	}
	if limit := h.maxPutBytes(); c.Request.Method == stdhttp.MethodPut && limit > 0 && c.Request.ContentLength > limit {
		h.status(c, stdhttp.StatusRequestEntityTooLarge)
		return
	}
	if holds := h.changes(c, name); holds != nil {
		// A change evaluates If, confirms the locks and makes the change
		// holding the names it touches, so that no LOCK is granted and no
		// other change made on them in between.
		h.withNamespace(c, holds, false, func(release func()) {
			if !untilAnswered(c, release) {
				defer release()
			}
			now := time.Now()
			submitted, status := h.checkIf(c, name, now)
			if status != 0 {
				h.status(c, status)
				return
			}
			submitted, err := h.owned(c, now, submitted)
			if err != nil {
				h.fail(c, err)
				return
			}
			switch c.Request.Method {
			case stdhttp.MethodPut:
				h.put(c, name, now, submitted)
			case stdhttp.MethodDelete:
				h.delete(c, name, now, submitted)
			case "MKCOL":
				h.mkcol(c, name, now, submitted)
			case "COPY":
				h.copyMove(c, name, now, submitted, false)
			case "MOVE":
				h.copyMove(c, name, now, submitted, true)
			case "PROPPATCH":
				h.proppatch(c, name, now, submitted)
			}
		})
		return
	}
	switch c.Request.Method {
	case stdhttp.MethodOptions, stdhttp.MethodGet, stdhttp.MethodHead, "PROPFIND", "LOCK", "UNLOCK":
	default:
		_ = c.WriteResponse(fibhttp.Response{
			StatusCode: stdhttp.StatusMethodNotAllowed,
			Header:     stdhttp.Header{"Allow": {allowed(true, true)}},
		})
		return
	}
	serve := func() {
		now := time.Now()
		// An If header that tests an entity tag looks the resource up.
		submitted, status := h.checkIf(c, name, now)
		if status != 0 {
			h.status(c, status)
			return
		}
		switch c.Request.Method {
		case stdhttp.MethodOptions:
			h.options(c, name)
		case stdhttp.MethodGet, stdhttp.MethodHead:
			h.get(c, name)
		case "PROPFIND":
			h.propfind(c, name, now)
		case "LOCK":
			h.lock(c, name, now, submitted)
		case "UNLOCK":
			h.unlock(c, name, now)
		}
	}
	if c.Request.Method == "UNLOCK" && !ifTestsETag(c) && h.LockSystem == nil {
		serve()
		return
	}
	h.run(c, serve, nil)
}

// changes returns the namespace holds of a method that changes the tree,
// nil for one that does not: exclusive on what it changes, deep for a
// subtree, and shared on the collection it adds a member to or removes one
// from, whose lock state guards its membership, and on what a COPY reads.
func (h *Handler) changes(c *fibhttp.Context, name string) []nsHold {
	member := func(holds []nsHold, name string) []nsHold {
		if name == "/" {
			return holds
		}
		return append(holds, nsHold{name: parentName(name)})
	}
	switch c.Request.Method {
	case stdhttp.MethodPut, "MKCOL":
		return member([]nsHold{{name: name, exclusive: true}}, name)
	case "PROPPATCH":
		return []nsHold{{name: name, exclusive: true}}
	case stdhttp.MethodDelete:
		return member([]nsHold{{name: name, deep: true, exclusive: true}}, name)
	case "COPY", "MOVE":
		move := c.Request.Method == "MOVE"
		holds := []nsHold{{name: name, deep: true, exclusive: move}}
		if move {
			holds = member(holds, name)
		}
		// A Destination copyMove refuses needs no hold beyond the source.
		if dest := c.Request.Header.Get("Destination"); dest != "" {
			if dst, ok := h.urlName(c, dest); ok {
				holds = member(append(holds, nsHold{name: dst, deep: true, exclusive: true}), dst)
			}
		}
		return holds
	}
	return nil
}

// owned drops from submitted, when the Handler has a Principal, the tokens
// of locks another principal took, which this request does not hold.
func (h *Handler) owned(c *fibhttp.Context, now time.Time, submitted map[string]bool) (map[string]bool, error) {
	if h.Principal == nil || len(submitted) == 0 {
		return submitted, nil
	}
	who := h.Principal(c)
	ls := h.locks()
	for token := range submitted {
		l, err := ls.Get(now, token)
		if errors.Is(err, ErrLockSystemUnavailable) {
			return nil, err
		}
		if err != nil || l.Principal != who {
			delete(submitted, token)
		}
	}
	return submitted, nil
}

// lookup returns the locks that cover name, as LockSystem.Lookup does, and
// an error wrapping ErrLockSystemUnavailable when a LookupErrer fails.
func (h *Handler) lookup(now time.Time, name string, deep bool) ([]Lock, error) {
	ls := h.locks()
	le, ok := ls.(LookupErrer)
	if !ok {
		return ls.Lookup(now, name, deep), nil
	}
	locks, err := le.LookupErr(now, name, deep)
	if err != nil && !errors.Is(err, ErrLockSystemUnavailable) {
		err = fmt.Errorf("%w: %w", ErrLockSystemUnavailable, err)
	}
	return locks, err
}

// unavailable is what confirmLocks returns when the LockSystem could not be
// asked, which locked answers 503.
var unavailable = &Lock{}

// principal is who sends the request, "" when the Handler has no Principal.
func (h *Handler) principal(c *fibhttp.Context) string {
	if h.Principal == nil {
		return ""
	}
	return h.Principal(c)
}

// status answers with a status and its text.
func (h *Handler) status(c *fibhttp.Context, status int) {
	h.respond(c, status, nil, nil)
}

func (h *Handler) respond(c *fibhttp.Context, status int, header stdhttp.Header, body []byte) {
	if status == stdhttp.StatusServiceUnavailable && header.Get("Retry-After") == "" {
		if header == nil {
			header = stdhttp.Header{}
		}
		header.Set("Retry-After", "5")
	}
	if body == nil && status >= 400 {
		body = []byte(stdhttp.StatusText(status) + "\n")
		if header == nil {
			header = stdhttp.Header{}
		}
		header.Set("Content-Type", "text/plain; charset=utf-8")
	}
	_ = c.WriteResponse(fibhttp.Response{StatusCode: status, Header: header, Body: body})
}

func (h *Handler) respondXML(c *fibhttp.Context, status int, header stdhttp.Header, body []byte) {
	if header == nil {
		header = stdhttp.Header{}
	}
	header.Set("Content-Type", "application/xml; charset=utf-8")
	h.respond(c, status, header, body)
}

// fail answers an error with the status it maps to.
func (h *Handler) fail(c *fibhttp.Context, err error) {
	status := errStatus(err)
	if status >= 500 && h.Logger != nil {
		h.Logger(c, err)
	}
	h.status(c, status)
}

func errStatus(err error) int {
	switch {
	case errors.Is(err, os.ErrNotExist):
		return stdhttp.StatusNotFound
	case errors.Is(err, os.ErrExist):
		return stdhttp.StatusMethodNotAllowed
	case errors.Is(err, os.ErrPermission), errors.Is(err, errInvalidName):
		return stdhttp.StatusForbidden
	case errors.Is(err, errTooLarge):
		return stdhttp.StatusRequestEntityTooLarge
	case errors.Is(err, errBadXML):
		return stdhttp.StatusBadRequest
	case errors.Is(err, ErrLockSystemUnavailable):
		return stdhttp.StatusServiceUnavailable
	}
	return stdhttp.StatusInternalServerError
}

// parentName is the name of the collection name is in.
func parentName(name string) string { return path.Dir(name) }

// depth parses the Depth header, def when there is none.
func depth(c *fibhttp.Context, def int) (int, bool) {
	switch strings.ToLower(strings.TrimSpace(c.Request.Header.Get("Depth"))) {
	case "":
		return def, true
	case "0":
		return 0, true
	case "1":
		return 1, true
	case "infinity":
		return infiniteDepth, true
	}
	return 0, false
}

// checkIf evaluates the If header (RFC 4918, 10.4): it answers 412 when no
// list in it holds, and returns the lock tokens it submits.
func (h *Handler) checkIf(c *fibhttp.Context, name string, now time.Time) (map[string]bool, int) {
	v := c.Request.Header.Get("If")
	if v == "" {
		return nil, 0
	}
	lists, err := parseIf(v)
	if err != nil {
		return nil, stdhttp.StatusBadRequest
	}
	ctx := c.Context()
	submitted := map[string]bool{}
	holds := false
	var lerr error
	for _, list := range lists {
		for _, cond := range list.conditions {
			if cond.token != "" && !cond.not {
				submitted[cond.token] = true
			}
		}
		if holds {
			continue
		}
		target := name
		if list.resource != "" {
			n, ok := h.urlName(c, list.resource)
			if !ok {
				continue
			}
			target = n
		}
		holds, lerr = h.listHolds(ctx, now, target, list)
		if lerr != nil {
			if h.Logger != nil {
				h.Logger(c, lerr)
			}
			return nil, stdhttp.StatusServiceUnavailable
		}
	}
	if !holds {
		return nil, stdhttp.StatusPreconditionFailed
	}
	return submitted, 0
}

func (h *Handler) listHolds(ctx context.Context, now time.Time, name string, list ifList) (bool, error) {
	var locks []Lock
	looked := false
	etag, tagged := "", false
	for _, cond := range list.conditions {
		var ok bool
		if cond.token != "" {
			if !looked {
				var err error
				if locks, err = h.lookup(now, name, false); err != nil {
					return false, err
				}
				looked = true
			}
			for _, l := range locks {
				if l.Token == cond.token {
					ok = true
					break
				}
			}
		} else {
			if !tagged {
				if info, err := h.FileSystem.Stat(ctx, name); err == nil {
					etag = etagOf(info)
				}
				tagged = true
			}
			ok = etag != "" && strings.TrimPrefix(cond.etag, "W/") == etag
		}
		if ok == cond.not {
			return false, nil
		}
	}
	return true, nil
}

// lockCheck is a resource a request changes: deep for a whole subtree, and
// member when the request adds or removes it from its parent collection,
// which a lock on the parent protects.
type lockCheck struct {
	name   string
	deep   bool
	member bool
}

// confirmLocks returns the first lock the request must hold the token of
// but did not submit, or nil when it may go ahead.
func (h *Handler) confirmLocks(now time.Time, submitted map[string]bool, checks ...lockCheck) *Lock {
	for _, check := range checks {
		locks, err := h.lookup(now, check.name, check.deep)
		if err == nil && check.member && check.name != "/" {
			var more []Lock
			more, err = h.lookup(now, parentName(check.name), false)
			locks = append(locks, more...)
		}
		if err != nil {
			return unavailable
		}
		for i := range locks {
			if !submitted[locks[i].Token] {
				return &locks[i]
			}
		}
	}
	return nil
}

// locked answers 423 Locked for a lock whose token was not submitted, and
// 503 when the LockSystem could not be asked.
func (h *Handler) locked(c *fibhttp.Context, l *Lock) {
	if l == unavailable {
		h.fail(c, ErrLockSystemUnavailable)
		return
	}
	var b bytes.Buffer
	b.WriteString(xmlHead + `<D:error xmlns:D="DAV:"><D:lock-token-submitted><D:href>`)
	escapeAttr(&b, h.href(l.Root, false))
	b.WriteString(`</D:href></D:lock-token-submitted></D:error>`)
	h.respondXML(c, stdhttp.StatusLocked, nil, b.Bytes())
}

// dropLocks removes the locks rooted at name or below it, which a resource
// deleted or moved away takes with it.
// A LockSystem that cannot be asked keeps them until they expire, which is
// told to Logger.
func (h *Handler) dropLocks(c *fibhttp.Context, now time.Time, name string) {
	locks, err := h.lookup(now, name, true)
	for _, l := range locks {
		if l.Root == name || isBelow(l.Root, name) {
			if uerr := h.locks().Unlock(now, l.Token); err == nil && errors.Is(uerr, ErrLockSystemUnavailable) {
				err = uerr
			}
		}
	}
	if err != nil && h.Logger != nil {
		h.Logger(c, fmt.Errorf("webdav: locks under %s left to expire: %w", name, err))
	}
}

func allowed(exists, dir bool) string {
	switch {
	case !exists:
		return "OPTIONS, LOCK, PUT, MKCOL"
	case dir:
		return "OPTIONS, LOCK, DELETE, PROPPATCH, COPY, MOVE, UNLOCK, PROPFIND, GET, HEAD"
	}
	return "OPTIONS, LOCK, GET, HEAD, PUT, DELETE, PROPPATCH, COPY, MOVE, UNLOCK, PROPFIND"
}

// readOnlyAllowed is the Allow header of a ReadOnly Handler's resource.
const readOnlyAllowed = "OPTIONS, GET, HEAD, PROPFIND"

// hidden reports whether a segment of name is hidden by Hide.
func (h *Handler) hidden(name string) bool {
	if h.Hide == nil {
		return false
	}
	for name != "" {
		seg := name
		if i := strings.IndexByte(name, '/'); i >= 0 {
			seg, name = name[:i], name[i+1:]
		} else {
			name = ""
		}
		if seg != "" && h.Hide(seg) {
			return true
		}
	}
	return false
}

func (h *Handler) options(c *fibhttp.Context, name string) {
	info, err := h.FileSystem.Stat(c.Context(), name)
	if h.ReadOnly {
		allow := "OPTIONS"
		if err == nil {
			allow = readOnlyAllowed
		}
		_ = c.WriteResponse(fibhttp.Response{
			StatusCode: stdhttp.StatusOK,
			Header: stdhttp.Header{
				"Allow":         {allow},
				"Dav":           {"1"},
				"Ms-Author-Via": {"DAV"},
			},
		})
		return
	}
	_ = c.WriteResponse(fibhttp.Response{
		StatusCode: stdhttp.StatusOK,
		Header: stdhttp.Header{
			"Allow":         {allowed(err == nil, err == nil && info.IsDir())},
			"Dav":           {"1, 2"},
			"Ms-Author-Via": {"DAV"},
		},
	})
}

// ETager is an os.FileInfo that knows the ETag of what it describes, which
// a FileSystem of its own gives when modification time and size cannot tell
// two contents apart. MemFS's file information is one.
type ETager interface {
	ETag() string
}

// etagOf is the ETag of the content info describes: the ETager's, else one
// of its modification time and size, and its inode where the platform has
// one. Dir gives every file it writes a modification time of its own (see
// Dir.stampWrite), so that two writes of one size in quick succession differ
// though the file system's clock is coarse and the inode is reused.
func etagOf(info os.FileInfo) string {
	if e, ok := info.(ETager); ok {
		return e.ETag()
	}
	if ino, ok := inodeOf(info); ok {
		return fmt.Sprintf(`"%x%x-%x"`, info.ModTime().UnixNano(), info.Size(), ino)
	}
	return fmt.Sprintf(`"%x%x"`, info.ModTime().UnixNano(), info.Size())
}

func contentType(name string) string {
	if t := mime.TypeByExtension(path.Ext(name)); t != "" {
		return t
	}
	return "application/octet-stream"
}

// activeContent reports whether a file of media type ctype is one a browser
// runs script in, or that can pull script in, when it opens it: HTML, SVG and
// other XML, and JavaScript.
func activeContent(ctype string) bool {
	t, _, err := mime.ParseMediaType(ctype)
	if err != nil {
		// Unparsable: taken as active, which costs nothing but the sandbox.
		return true
	}
	switch {
	case t == "text/html", t == "application/xhtml+xml", t == "image/svg+xml",
		t == "text/xml", t == "application/xml", strings.HasSuffix(t, "+xml"),
		t == "text/xsl", t == "application/xslt+xml",
		t == "text/javascript", t == "application/javascript", t == "application/x-javascript",
		t == "application/ecmascript", t == "text/ecmascript":
		return true
	}
	return false
}

// fileHeader sets the header GET and HEAD of a file answer with: its
// Etag and Content-Type, nosniff, so that a browser keeps to that type
// rather than guess an active one from what the file holds, and, for a file
// of an active type, unless InlineActiveContent, a sandbox, so that HTML or
// SVG anyone could upload opens in an origin of its own, with no script, and
// cannot act on the server's origin with its visitors' credentials.
func (h *Handler) fileHeader(header stdhttp.Header, name string, info os.FileInfo) {
	ctype := contentType(name)
	header.Set("Etag", etagOf(info))
	header.Set("Content-Type", ctype)
	header.Set("X-Content-Type-Options", "nosniff")
	if !h.InlineActiveContent && activeContent(ctype) {
		header.Set("Content-Security-Policy", "sandbox")
	}
}

func (h *Handler) get(c *fibhttp.Context, name string) {
	ctx := c.Context()
	info, err := h.FileSystem.Stat(ctx, name)
	if err != nil {
		h.fail(c, err)
		return
	}
	if info.IsDir() && h.NoListing {
		h.status(c, stdhttp.StatusForbidden)
		return
	}
	f, err := h.FileSystem.OpenFile(ctx, name, os.O_RDONLY, 0)
	if err != nil {
		h.fail(c, err)
		return
	}
	if h.Offload != nil && !info.IsDir() {
		h.sendFile(c, name, info, f)
		return
	}
	defer f.Close()
	if info.IsDir() {
		h.listing(c, name, f)
		return
	}
	h.fileHeader(c.Header(), name, info)
	stdhttp.ServeContent(c, c.Request, path.Base(name), info.ModTime(), f)
}

// errListingFull stops a listing's read of its collection at MaxListing.
var errListingFull = errors.New("webdav: listing full")

// maxPutBytes is the bound on a PUT's body MaxPutBytes sets, or zero for
// none.
func (h *Handler) maxPutBytes() int64 {
	switch {
	case h.MaxPutBytes == 0:
		return DefaultMaxPutBytes
	case h.MaxPutBytes < 0:
		return 0
	}
	return h.MaxPutBytes
}

// listing answers GET on a collection with an HTML list of its members, at
// most MaxListing of them.
func (h *Handler) listing(c *fibhttp.Context, name string, f File) {
	limit := h.MaxListing
	if limit == 0 {
		limit = DefaultMaxListing
	}
	var infos []os.FileInfo
	truncated := false
	if err := readdirAll(f, func(info os.FileInfo) error {
		if h.Hide != nil && h.Hide(info.Name()) {
			return nil
		}
		if limit > 0 && len(infos) >= limit {
			truncated = true
			return errListingFull
		}
		infos = append(infos, info)
		return nil
	}); err != nil && err != errListingFull {
		h.fail(c, err)
		return
	}
	sort.Slice(infos, func(i, j int) bool { return infos[i].Name() < infos[j].Name() })
	var b bytes.Buffer
	title := html.EscapeString(name)
	b.WriteString("<!doctype html>\n<meta charset=\"utf-8\">\n<title>" + title + "</title>\n<h1>" + title + "</h1>\n<ul>\n")
	if name != "/" {
		b.WriteString("<li><a href=\"../\">../</a></li>\n")
	}
	for _, info := range infos {
		n := info.Name()
		if info.IsDir() {
			n += "/"
		}
		ref := (&url.URL{Path: n}).EscapedPath()
		if strings.Contains(n, ":") {
			ref = "./" + ref
		}
		b.WriteString("<li><a href=\"" + html.EscapeString(ref) + "\">" + html.EscapeString(n) + "</a></li>\n")
	}
	b.WriteString("</ul>\n")
	if truncated {
		b.WriteString("<p>Only " + strconv.Itoa(len(infos)) + " members are listed; the others are left out.</p>\n")
	}
	if c.Request.Method == stdhttp.MethodHead {
		_ = c.WriteResponse(fibhttp.Response{StatusCode: stdhttp.StatusOK, Header: stdhttp.Header{
			"Content-Type": {"text/html; charset=utf-8"},
		}})
		return
	}
	_ = c.Respond(stdhttp.StatusOK, "text/html; charset=utf-8", b.Bytes())
}

// hasBody reports whether the request carries a body.
func hasBody(c *fibhttp.Context) bool {
	return c.Request.ContentLength > 0 || c.RequestBody() != nil || len(c.Body()) > 0
}

var errTooLarge = errors.New("webdav: request body too large")

// readBody hands fn the whole request body: at once when it arrived before
// the handler ran, and once it has when it streams, then through run, so
// that fn runs where FileSystem work runs either way. A body over max is
// errTooLarge.
func (h *Handler) readBody(c *fibhttp.Context, fn func(body []byte, err error)) {
	limit := h.MaxXMLBytes
	if limit <= 0 {
		limit = DefaultMaxXMLBytes
	}
	if c.RequestBody() == nil {
		body := c.Body()
		if int64(len(body)) > limit {
			fn(nil, errTooLarge)
			return
		}
		fn(body, nil)
		return
	}
	var (
		buf    []byte
		failed bool
	)
	c.OnBody(func(data []byte, fin bool, err error) {
		if err != nil || failed {
			return
		}
		if int64(len(buf)+len(data)) > limit {
			failed = true
			fn(nil, errTooLarge)
			return
		}
		buf = append(buf, data...)
		if fin {
			h.run(c, func() { fn(buf, nil) }, nil)
		}
	})
}

// errPutGivenUp is what OnPut is told of an upload given up before its body
// was whole.
var errPutGivenUp = errors.New("webdav: PUT given up: its body failed, passed MaxPutBytes or was refused")

func (h *Handler) put(c *fibhttp.Context, name string, now time.Time, submitted map[string]bool) {
	ctx := c.Context()
	if c.Request.Header.Get("Content-Range") != "" {
		h.status(c, stdhttp.StatusBadRequest)
		return
	}
	info, err := h.FileSystem.Stat(ctx, name)
	exists := err == nil
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		// Such as a symbolic link that leads out of a Dir, which the
		// rename below would otherwise replace.
		h.fail(c, err)
		return
	}
	if exists && info.IsDir() {
		h.status(c, stdhttp.StatusMethodNotAllowed)
		return
	}
	if !exists {
		if parent, err := h.FileSystem.Stat(ctx, parentName(name)); err != nil || !parent.IsDir() {
			h.status(c, stdhttp.StatusConflict)
			return
		}
	}
	if l := h.confirmLocks(now, submitted, lockCheck{name: name, member: !exists}); l != nil {
		h.locked(c, l)
		return
	}
	// The body goes into a temporary file beside the target, which replaces
	// it only once the body has arrived whole and been written: an upload
	// that fails leaves the old content, and a GET meanwhile reads all of it.
	perm := os.FileMode(0o666)
	var old os.FileInfo
	if exists {
		perm, old = info.Mode().Perm(), info
	}
	f, tmp, err := h.createTemp(ctx, parentName(name), perm)
	if err != nil {
		h.fail(c, err)
		return
	}
	// got is how many bytes of the body the PUT took, for OnPut.
	var (
		got func() int64
		w   *putWriter
	)
	report := func(err error) {
		if h.OnPut != nil {
			h.OnPut(name, got(), err)
		}
	}
	abort := func() {
		_ = f.Close()
		_ = h.FileSystem.RemoveAll(cleanupContext(ctx), tmp)
		report(errPutGivenUp)
	}
	finish := func(werr error) {
		if werr == nil && exists {
			werr = h.keepState(ctx, name, info, f, tmp)
		}
		if cerr := f.Close(); werr == nil {
			werr = cerr
		}
		if werr == nil {
			werr = h.replace(ctx, tmp, name, old)
		}
		if werr != nil {
			_ = h.FileSystem.RemoveAll(cleanupContext(ctx), tmp)
			report(werr)
			h.fail(c, werr)
			return
		}
		report(nil)
		header := stdhttp.Header{}
		if info, err := h.FileSystem.Stat(ctx, name); err == nil {
			header.Set("Etag", etagOf(info))
		}
		status := stdhttp.StatusNoContent
		if !exists {
			status = stdhttp.StatusCreated
		}
		h.respond(c, status, header, nil)
	}
	limit := h.maxPutBytes()
	if c.RequestBody() == nil {
		n := int64(len(c.Body()))
		got = func() int64 { return n }
		if limit > 0 && int64(len(c.Body())) > limit {
			abort()
			h.status(c, stdhttp.StatusRequestEntityTooLarge)
			return
		}
		_, err := f.Write(c.Body())
		finish(err)
		return
	}
	if h.Offload == nil {
		var (
			werr     error
			received int64
			over     bool
		)
		got = func() int64 { return received }
		c.OnBody(func(data []byte, fin bool, err error) {
			if over {
				return
			}
			if err != nil {
				abort()
				return
			}
			if received += int64(len(data)); limit > 0 && received > limit {
				over = true
				abort()
				h.status(c, stdhttp.StatusRequestEntityTooLarge)
				return
			}
			if werr == nil && len(data) > 0 {
				_, werr = f.Write(data)
			}
			if fin {
				finish(werr)
			}
		})
		return
	}
	w = &putWriter{h: h, c: c, f: f, abort: abort, finish: finish}
	got = func() int64 {
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.received
	}
	c.OnBody(w.body)
}

func (h *Handler) delete(c *fibhttp.Context, name string, now time.Time, submitted map[string]bool) {
	ctx := c.Context()
	if d, ok := depth(c, infiniteDepth); !ok || d != infiniteDepth {
		h.status(c, stdhttp.StatusBadRequest)
		return
	}
	if _, err := h.FileSystem.Stat(ctx, name); err != nil {
		h.fail(c, err)
		return
	}
	if l := h.confirmLocks(now, submitted, lockCheck{name: name, deep: true, member: true}); l != nil {
		h.locked(c, l)
		return
	}
	if err := h.FileSystem.RemoveAll(ctx, name); err != nil {
		h.fail(c, err)
		return
	}
	h.dropLocks(c, now, name)
	h.status(c, stdhttp.StatusNoContent)
}

func (h *Handler) mkcol(c *fibhttp.Context, name string, now time.Time, submitted map[string]bool) {
	ctx := c.Context()
	if hasBody(c) {
		h.status(c, stdhttp.StatusUnsupportedMediaType)
		return
	}
	if _, err := h.FileSystem.Stat(ctx, name); err == nil {
		h.status(c, stdhttp.StatusMethodNotAllowed)
		return
	}
	if parent, err := h.FileSystem.Stat(ctx, parentName(name)); err != nil || !parent.IsDir() {
		h.status(c, stdhttp.StatusConflict)
		return
	}
	if l := h.confirmLocks(now, submitted, lockCheck{name: name, member: true}); l != nil {
		h.locked(c, l)
		return
	}
	if err := h.FileSystem.Mkdir(ctx, name, 0o777); err != nil {
		h.fail(c, err)
		return
	}
	h.status(c, stdhttp.StatusCreated)
}

func (h *Handler) copyMove(c *fibhttp.Context, name string, now time.Time, submitted map[string]bool, move bool) {
	ctx := c.Context()
	dest := c.Request.Header.Get("Destination")
	if dest == "" {
		h.status(c, stdhttp.StatusBadRequest)
		return
	}
	dst, ok := h.urlPath(c, dest)
	if !ok {
		h.status(c, stdhttp.StatusBadGateway)
		return
	}
	if dst == name || isBelow(dst, name) || name == "/" || isReserved(dst) || h.hidden(dst) {
		h.status(c, stdhttp.StatusForbidden)
		return
	}
	overwrite := true
	switch c.Request.Header.Get("Overwrite") {
	case "", "T", "t":
	case "F", "f":
		overwrite = false
	default:
		h.status(c, stdhttp.StatusBadRequest)
		return
	}
	d, ok := depth(c, infiniteDepth)
	if !ok || d == 1 || move && d != infiniteDepth {
		h.status(c, stdhttp.StatusBadRequest)
		return
	}
	info, err := h.FileSystem.Stat(ctx, name)
	if err != nil {
		h.fail(c, err)
		return
	}
	if parent, err := h.FileSystem.Stat(ctx, parentName(dst)); err != nil || !parent.IsDir() {
		h.status(c, stdhttp.StatusConflict)
		return
	}
	dstInfo, err := h.FileSystem.Stat(ctx, dst)
	exists := err == nil
	if !exists {
		dstInfo = nil
	}
	if exists && !overwrite {
		h.status(c, stdhttp.StatusPreconditionFailed)
		return
	}
	checks := []lockCheck{{name: dst, deep: true, member: !exists}}
	if move {
		checks = append(checks, lockCheck{name: name, deep: true, member: true})
	}
	if l := h.confirmLocks(now, submitted, checks...); l != nil {
		h.locked(c, l)
		return
	}
	// What is at dst is replaced only once the move or the copy has
	// succeeded (see replace), and a COPY builds its tree under a reserved
	// name first: a failure leaves dst as it was, and no half-made copy.
	if move {
		err = h.replace(ctx, name, dst, dstInfo)
		if err == nil {
			h.dropLocks(c, now, name)
		}
	} else {
		tmp := tempName(parentName(dst))
		err = h.copyTree(ctx, name, tmp, info, d)
		if err == nil {
			err = h.replace(ctx, tmp, dst, dstInfo)
		}
		if err != nil {
			_ = h.FileSystem.RemoveAll(cleanupContext(ctx), tmp)
		}
	}
	if err != nil {
		h.fail(c, err)
		return
	}
	if exists {
		h.dropLocks(c, now, dst)
	}
	if exists {
		h.status(c, stdhttp.StatusNoContent)
		return
	}
	h.status(c, stdhttp.StatusCreated)
}

// copyTree copies src to dst, a collection's members too unless depth is 0.
// A member that is a symbolic link to a collection is copied as an empty
// collection, so that a link cycle cannot make the copy endless.
func (h *Handler) copyTree(ctx context.Context, src, dst string, info os.FileInfo, depth int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	fs := h.FileSystem
	if info.IsDir() {
		if err := fs.Mkdir(ctx, dst, info.Mode().Perm()); err != nil {
			return err
		}
		sf, err := fs.OpenFile(ctx, src, os.O_RDONLY, 0)
		if err != nil {
			return err
		}
		defer sf.Close()
		if err := h.copyDeadProps(ctx, sf, nil, dst); err != nil {
			return err
		}
		if depth == 0 {
			return nil
		}
		return readdirAll(sf, func(ci os.FileInfo) error {
			child := path.Join(src, ci.Name())
			d := depth
			if ci.Mode()&os.ModeSymlink != 0 {
				var err error
				if ci, err = fs.Stat(ctx, child); err != nil {
					return nil
				}
				d = 0
			}
			return h.copyTree(ctx, child, path.Join(dst, ci.Name()), ci, d)
		})
	}
	sf, err := fs.OpenFile(ctx, src, os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	defer sf.Close()
	df, err := fs.OpenFile(ctx, dst, os.O_RDWR|os.O_CREATE|os.O_EXCL, info.Mode().Perm())
	if err != nil {
		return err
	}
	if _, err := io.Copy(df, sf); err != nil {
		_ = df.Close()
		return err
	}
	// The dead properties go over once the copy is closed: one may set its
	// modification time (Dir's Win32LastModifiedTime), which closing a file
	// written to would set again (Dir gives every write a time of its own).
	if err := df.Close(); err != nil {
		return err
	}
	return h.copyDeadProps(ctx, sf, nil, dst)
}

// copyDeadProps copies the dead properties of from to dst, opening dst when
// to is nil.
func (h *Handler) copyDeadProps(ctx context.Context, from, to File, dst string) error {
	holder, ok := from.(DeadPropsHolder)
	if !ok {
		return nil
	}
	props, err := holder.DeadProps()
	if err != nil || len(props) == 0 {
		return err
	}
	if to == nil {
		f, err := h.FileSystem.OpenFile(ctx, dst, os.O_RDONLY, 0)
		if err != nil {
			return err
		}
		defer f.Close()
		to = f
	}
	target, ok := to.(DeadPropsHolder)
	if !ok {
		return nil
	}
	patch := Proppatch{Props: make([]Property, 0, len(props))}
	for _, p := range props {
		patch.Props = append(patch.Props, p)
	}
	return target.Patch([]Proppatch{patch})
}

func (h *Handler) unlock(c *fibhttp.Context, name string, now time.Time) {
	v := strings.TrimSpace(c.Request.Header.Get("Lock-Token"))
	if len(v) < 2 || v[0] != '<' || v[len(v)-1] != '>' {
		h.status(c, stdhttp.StatusBadRequest)
		return
	}
	token := v[1 : len(v)-1]
	ls := h.locks()
	locks, err := h.lookup(now, name, false)
	if err != nil {
		h.fail(c, err)
		return
	}
	for _, l := range locks {
		if l.Token == token {
			if h.Principal != nil && l.Principal != h.Principal(c) {
				h.status(c, stdhttp.StatusForbidden)
				return
			}
			if err := ls.Unlock(now, token); errors.Is(err, ErrLockSystemUnavailable) {
				h.fail(c, err)
				return
			} else if err != nil {
				break
			}
			h.status(c, stdhttp.StatusNoContent)
			return
		}
	}
	h.respondXML(c, stdhttp.StatusConflict, nil,
		[]byte(xmlHead+`<D:error xmlns:D="DAV:"><D:lock-token-matches-request-uri/></D:error>`))
}

// timeout is the duration a LOCK's Timeout header gets, capped by
// MaxLockTimeout.
func (h *Handler) timeout(c *fibhttp.Context) time.Duration {
	limit := h.MaxLockTimeout
	if limit == 0 {
		limit = DefaultMaxLockTimeout
	}
	want := time.Duration(0)
	for _, v := range strings.Split(c.Request.Header.Get("Timeout"), ",") {
		v = strings.TrimSpace(v)
		if strings.EqualFold(v, "Infinite") {
			want = -1
			break
		}
		if len(v) > 7 && strings.EqualFold(v[:7], "Second-") {
			if n, err := strconv.ParseUint(v[7:], 10, 32); err == nil {
				want = time.Duration(n) * time.Second
				break
			}
		}
	}
	switch {
	case limit < 0 && want == 0:
		return -1
	case limit < 0:
		return want
	case want <= 0 || want > limit:
		return limit
	}
	return want
}

func (h *Handler) lock(c *fibhttp.Context, name string, now time.Time, submitted map[string]bool) {
	d, ok := depth(c, infiniteDepth)
	if !ok || d == 1 {
		h.status(c, stdhttp.StatusBadRequest)
		return
	}
	duration := h.timeout(c)
	h.readBody(c, func(body []byte, err error) {
		if err != nil {
			h.fail(c, err)
			return
		}
		ls := h.locks()
		if len(bytes.TrimSpace(body)) == 0 {
			// A refresh, of the lock whose token the If header submits.
			locks, err := h.lookup(now, name, false)
			if err != nil {
				h.fail(c, err)
				return
			}
			for _, l := range locks {
				if submitted[l.Token] {
					if h.Principal != nil && l.Principal != h.Principal(c) {
						h.status(c, stdhttp.StatusForbidden)
						return
					}
					refreshed, err := ls.Refresh(now, l.Token, duration)
					if errors.Is(err, ErrLockSystemUnavailable) {
						h.fail(c, err)
						return
					} else if err != nil {
						break
					}
					h.respondXML(c, stdhttp.StatusOK, nil, h.lockBody(now, refreshed))
					return
				}
			}
			h.status(c, stdhttp.StatusPreconditionFailed)
			return
		}
		info, err := parseLockInfo(body)
		if err != nil {
			h.fail(c, err)
			return
		}
		// The lock is granted holding its root shared, deep for depth
		// infinity, so that it waits for a change under way there, and the
		// parent the empty resource it may create goes into.
		holds := []nsHold{{name: name, deep: d != 0}}
		if name != "/" {
			holds = append(holds, nsHold{name: parentName(name)})
		}
		h.withNamespace(c, holds, true, func(release func()) {
			defer release()
			h.createLock(c, name, time.Now(), duration, d, info)
		})
	})
}

// createLock grants a new lock on name.
func (h *Handler) createLock(c *fibhttp.Context, name string, now time.Time, duration time.Duration, d int, info lockInfo) {
	ctx := c.Context()
	ls := h.locks()
	_, err := h.FileSystem.Stat(ctx, name)
	exists := err == nil
	if !exists {
		if parent, err := h.FileSystem.Stat(ctx, parentName(name)); err != nil || !parent.IsDir() {
			h.status(c, stdhttp.StatusConflict)
			return
		}
	}
	details := LockDetails{Root: name, Duration: duration, OwnerXML: info.owner, ZeroDepth: d == 0, Shared: info.shared, Principal: h.principal(c)}
	token, err := ls.Create(now, details)
	if errors.Is(err, ErrLocked) {
		h.status(c, stdhttp.StatusLocked)
		return
	}
	if errors.Is(err, ErrTooManyLocks) {
		h.respond(c, stdhttp.StatusServiceUnavailable, stdhttp.Header{"Retry-After": {"60"}}, nil)
		return
	}
	if err != nil {
		h.fail(c, err)
		return
	}
	status := stdhttp.StatusOK
	if !exists {
		// LOCK of an unmapped URL creates an empty resource (RFC 4918,
		// 7.3).
		f, err := h.FileSystem.OpenFile(ctx, name, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o666)
		if err == nil {
			err = f.Close()
		}
		if err != nil {
			_ = ls.Unlock(now, token)
			h.fail(c, err)
			return
		}
		status = stdhttp.StatusCreated
	}
	l := Lock{Token: token, LockDetails: details, Expires: expiry(now, duration)}
	h.respondXML(c, status, stdhttp.Header{"Lock-Token": {"<" + token + ">"}}, h.lockBody(now, l))
}

// lockBody is a LOCK response: the lockdiscovery of the lock granted.
func (h *Handler) lockBody(now time.Time, l Lock) []byte {
	var b bytes.Buffer
	b.WriteString(xmlHead + `<D:prop xmlns:D="DAV:"><D:lockdiscovery>`)
	h.activeLock(&b, now, l)
	b.WriteString("</D:lockdiscovery></D:prop>")
	return b.Bytes()
}

func (h *Handler) activeLock(b *bytes.Buffer, now time.Time, l Lock) {
	b.WriteString("<D:activelock><D:locktype><D:write/></D:locktype><D:lockscope>")
	if l.Shared {
		b.WriteString("<D:shared/>")
	} else {
		b.WriteString("<D:exclusive/>")
	}
	b.WriteString("</D:lockscope><D:depth>")
	if l.ZeroDepth {
		b.WriteString("0")
	} else {
		b.WriteString("infinity")
	}
	b.WriteString("</D:depth>")
	if l.OwnerXML != "" {
		b.WriteString("<D:owner>" + l.OwnerXML + "</D:owner>")
	}
	b.WriteString("<D:timeout>")
	if l.Expires.IsZero() {
		b.WriteString("Infinite")
	} else {
		left := (l.Expires.Sub(now) + time.Second - 1) / time.Second
		fmt.Fprintf(b, "Second-%d", max(left, 0))
	}
	b.WriteString("</D:timeout><D:locktoken><D:href>")
	escapeAttr(b, l.Token)
	b.WriteString("</D:href></D:locktoken><D:lockroot><D:href>")
	escapeAttr(b, h.href(l.Root, false))
	b.WriteString("</D:href></D:lockroot></D:activelock>")
}
