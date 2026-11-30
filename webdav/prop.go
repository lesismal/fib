//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"bytes"
	"context"
	"encoding/xml"
	"os"
	"path"
	"sort"
	"strconv"
	"time"

	stdhttp "net/http"

	fibhttp "github.com/lesismal/fib/http"
)

// liveProps are the DAV: properties the server computes, in the order
// allprop and propname list them. None can be set or removed by PROPPATCH.
var liveProps = []string{
	"resourcetype", "displayname", "getcontentlength", "getcontenttype",
	"getetag", "getlastmodified", "creationdate", "supportedlock", "lockdiscovery",
}

// namedOnlyProps are live properties a PROPFIND gets only by naming them, not
// through allprop or propname: the quota properties (RFC 4331, 3).
var namedOnlyProps = []string{"quota-available-bytes", "quota-used-bytes"}

func isLive(n xml.Name) bool {
	if n.Space != nsDAV {
		return false
	}
	for _, l := range liveProps {
		if l == n.Local {
			return true
		}
	}
	for _, l := range namedOnlyProps {
		if l == n.Local {
			return true
		}
	}
	return false
}

const supportedLock = "<D:lockentry><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockentry>" +
	"<D:lockentry><D:lockscope><D:shared/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockentry>"

// liveProp computes a live property of a resource, false for one it does not
// have: a collection has no content length, type or entity tag, and the root
// no display name.
func (h *Handler) liveProp(now time.Time, name string, info os.FileInfo, local string) ([]byte, bool) {
	dir := info.IsDir()
	var b bytes.Buffer
	switch local {
	case "resourcetype":
		if dir {
			b.WriteString("<D:collection/>")
		}
	case "displayname":
		if name == "/" {
			return nil, false
		}
		escapeAttr(&b, path.Base(name))
	case "getcontentlength":
		if dir {
			return nil, false
		}
		b.WriteString(strconv.FormatInt(info.Size(), 10))
	case "getcontenttype":
		if dir {
			return nil, false
		}
		escapeAttr(&b, contentType(name))
	case "getetag":
		if dir {
			return nil, false
		}
		escapeAttr(&b, etagOf(info))
	case "getlastmodified":
		b.WriteString(info.ModTime().UTC().Format(stdhttp.TimeFormat))
	case "creationdate":
		t, ok := creationTime(info)
		if !ok {
			return nil, false
		}
		b.WriteString(t.UTC().Format(time.RFC3339))
	case "quota-available-bytes", "quota-used-bytes":
		q, ok := h.FileSystem.(QuotaFileSystem)
		if !ok {
			return nil, false
		}
		// liveProp has no request context; Quota is a statfs at most.
		available, used, err := q.Quota(context.Background(), name)
		if err != nil {
			return nil, false
		}
		if local == "quota-available-bytes" {
			b.WriteString(strconv.FormatInt(available, 10))
		} else {
			b.WriteString(strconv.FormatInt(used, 10))
		}
	case "supportedlock":
		b.WriteString(supportedLock)
	case "lockdiscovery":
		locks := h.locks().Lookup(now, name, false)
		sort.Slice(locks, func(i, j int) bool { return locks[i].Token < locks[j].Token })
		for _, l := range locks {
			h.activeLock(&b, now, l)
		}
	default:
		return nil, false
	}
	return b.Bytes(), true
}

// deadPropsReader is a FileSystem that reads a resource's dead properties
// without opening it, as Dir does.
type deadPropsReader interface {
	deadProps(name string) (map[xml.Name]Property, error)
}

// deadProps returns the dead properties of a resource, nil for a
// FileSystem that keeps none.
func (h *Handler) deadProps(ctx context.Context, name string) (map[xml.Name]Property, error) {
	if r, ok := h.FileSystem.(deadPropsReader); ok {
		return r.deadProps(name)
	}
	f, err := h.FileSystem.OpenFile(ctx, name, os.O_RDONLY, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if holder, ok := f.(DeadPropsHolder); ok {
		return holder.DeadProps()
	}
	return nil, nil
}

// propstats answers a PROPFIND for one resource.
func (h *Handler) propstats(ctx context.Context, now time.Time, name string, info os.FileInfo, pf propfind) ([]propstat, error) {
	dead, err := h.deadProps(ctx, name)
	if err != nil {
		return nil, err
	}
	found := propstat{status: stdhttp.StatusOK, names: pf.propname}
	if pf.allprop || pf.propname {
		for _, local := range liveProps {
			if inner, ok := h.liveProp(now, name, info, local); ok {
				found.props = append(found.props, Property{XMLName: xml.Name{Space: nsDAV, Local: local}, InnerXML: inner})
			}
		}
		names := make([]xml.Name, 0, len(dead))
		for n := range dead {
			if !isLive(n) {
				names = append(names, n)
			}
		}
		sort.Slice(names, func(i, j int) bool {
			if names[i].Space != names[j].Space {
				return names[i].Space < names[j].Space
			}
			return names[i].Local < names[j].Local
		})
		for _, n := range names {
			found.props = append(found.props, dead[n])
		}
		return []propstat{found}, nil
	}
	missing := propstat{status: stdhttp.StatusNotFound, names: true}
	for _, n := range pf.props {
		if isLive(n) {
			if inner, ok := h.liveProp(now, name, info, n.Local); ok {
				found.props = append(found.props, Property{XMLName: n, InnerXML: inner})
				continue
			}
		} else if p, ok := dead[n]; ok {
			found.props = append(found.props, p)
			continue
		}
		missing.props = append(missing.props, Property{XMLName: n})
	}
	return []propstat{found, missing}, nil
}

func (h *Handler) propfind(c *fibhttp.Context, name string, now time.Time) {
	d, ok := depth(c, infiniteDepth)
	if !ok {
		h.status(c, stdhttp.StatusBadRequest)
		return
	}
	h.readBody(c, func(body []byte, err error) {
		if err != nil {
			h.fail(c, err)
			return
		}
		pf, err := parsePropfind(body)
		if err != nil {
			h.fail(c, err)
			return
		}
		ctx := c.Context()
		info, err := h.FileSystem.Stat(ctx, name)
		if err != nil {
			h.fail(c, err)
			return
		}
		ms := newMultistatus()
		err = h.walk(ctx, name, info, d, func(n string, fi os.FileInfo) error {
			stats, err := h.propstats(ctx, now, n, fi, pf)
			if err != nil {
				if os.IsNotExist(err) {
					// Gone since it was listed.
					return nil
				}
				return err
			}
			ms.response(h.href(n, fi.IsDir()), stats)
			return nil
		})
		if err != nil {
			h.fail(c, err)
			return
		}
		h.respondXML(c, stdhttp.StatusMultiStatus, nil, ms.bytes())
	})
}

// walk calls fn for name and the members below it, to depth. A member that
// is a symbolic link is reported as what it links to, but not descended
// into, so that a link cycle cannot make the walk endless.
func (h *Handler) walk(ctx context.Context, name string, info os.FileInfo, depth int, fn func(string, os.FileInfo) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := fn(name, info); err != nil {
		return err
	}
	if !info.IsDir() || depth == 0 {
		return nil
	}
	f, err := h.FileSystem.OpenFile(ctx, name, os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	infos, err := f.Readdir(0)
	_ = f.Close()
	if err != nil {
		return err
	}
	sort.Slice(infos, func(i, j int) bool { return infos[i].Name() < infos[j].Name() })
	next := depth
	if depth == 1 {
		next = 0
	}
	for _, ci := range infos {
		child := path.Join(name, ci.Name())
		if ci.Mode()&os.ModeSymlink != 0 {
			st, err := h.FileSystem.Stat(ctx, child)
			if err != nil {
				continue
			}
			if err := h.walk(ctx, child, st, 0, fn); err != nil {
				return err
			}
			continue
		}
		if err := h.walk(ctx, child, ci, next, fn); err != nil {
			return err
		}
	}
	return nil
}

func (h *Handler) proppatch(c *fibhttp.Context, name string, now time.Time, submitted map[string]bool) {
	h.readBody(c, func(body []byte, err error) {
		if err != nil {
			h.fail(c, err)
			return
		}
		patches, err := parsePropertyupdate(body)
		if err != nil {
			h.fail(c, err)
			return
		}
		ctx := c.Context()
		info, err := h.FileSystem.Stat(ctx, name)
		if err != nil {
			h.fail(c, err)
			return
		}
		if l := h.confirmLocks(now, submitted, lockCheck{name: name}); l != nil {
			h.locked(c, l)
			return
		}
		var all, protected []Property
		for _, patch := range patches {
			for _, p := range patch.Props {
				if isLive(p.XMLName) {
					protected = append(protected, p)
				} else {
					all = append(all, p)
				}
			}
		}
		var stats []propstat
		switch {
		case len(protected) > 0:
			// Nothing is changed when anything cannot be (RFC 4918, 9.2).
			stats = []propstat{
				{status: stdhttp.StatusForbidden, props: protected, names: true},
				{status: stdhttp.StatusFailedDependency, props: all, names: true},
			}
		default:
			status := h.patch(ctx, name, patches)
			stats = []propstat{{status: status, props: all, names: true}}
		}
		ms := newMultistatus()
		ms.response(h.href(name, info.IsDir()), stats)
		h.respondXML(c, stdhttp.StatusMultiStatus, nil, ms.bytes())
	})
}

// patch applies a PROPPATCH and returns the status of every property in it.
func (h *Handler) patch(ctx context.Context, name string, patches []Proppatch) int {
	f, err := h.FileSystem.OpenFile(ctx, name, os.O_RDONLY, 0)
	if err != nil {
		return errStatus(err)
	}
	defer f.Close()
	holder, ok := f.(DeadPropsHolder)
	if !ok {
		return stdhttp.StatusForbidden
	}
	if err := holder.Patch(patches); err != nil {
		return errStatus(err)
	}
	return stdhttp.StatusOK
}
