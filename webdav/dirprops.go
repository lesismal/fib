//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	stdhttp "net/http"
)

// propsDir is the hidden directory in each collection of a Dir that holds the
// dead properties of its members, one file each, and, in the root collection,
// those of the root as propsDir/propsDir. Every name starting with it is
// reserved, so that none of these, nor the temporary files they are written
// through, can be a resource's name.
const propsDir = ".davprops"

// isPropsElem reports whether a path element is Dir's own: one that starts
// with propsDir in any case, as a case-insensitive file system sees it, or,
// on Windows, the 8.3 short name such a name gets.
func isPropsElem(elem string) bool {
	if len(elem) >= len(propsDir) && strings.EqualFold(elem[:len(propsDir)], propsDir) {
		return true
	}
	if filepath.Separator == '\\' {
		// ".davprops..." gets a short name like "DAVPRO~1".
		up := strings.ToUpper(elem)
		return strings.HasPrefix(up, "DAVPRO~")
	}
	return false
}

// propsPath is the file holding the dead properties of the resource at rel,
// an os.Root path.
func propsPath(rel string) string {
	if rel == "." {
		return filepath.Join(propsDir, propsDir)
	}
	dir, base := filepath.Split(rel)
	return filepath.Join(dir, propsDir, base)
}

// storedProp is a Property as Dir writes it to disk.
type storedProp struct {
	Space string `json:"ns,omitempty"`
	Local string `json:"name"`
	Lang  string `json:"lang,omitempty"`
	XML   string `json:"xml,omitempty"`
}

// readProps returns the dead properties of the resource at rel; none when it
// has no sidecar file.
func (d *Dir) readProps(rel string) (map[xml.Name]Property, error) {
	data, err := d.root.ReadFile(propsPath(rel))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return map[xml.Name]Property{}, nil
		}
		return nil, confine(err)
	}
	var stored []storedProp
	if err := json.Unmarshal(data, &stored); err != nil {
		return nil, &os.PathError{Op: "read properties", Path: rel, Err: err}
	}
	props := make(map[xml.Name]Property, len(stored))
	for _, s := range stored {
		n := xml.Name{Space: s.Space, Local: s.Local}
		props[n] = Property{XMLName: n, Lang: s.Lang, InnerXML: []byte(s.XML)}
	}
	return props, nil
}

// writeProps replaces the sidecar file of the resource at rel, removing it
// when props is empty. It writes a temporary file and renames it over the old
// one, so that a crash leaves the old properties or the new ones, never a
// mix. It is called with d.mu held.
func (d *Dir) writeProps(rel string, props map[xml.Name]Property) error {
	target := propsPath(rel)
	if len(props) == 0 {
		if err := d.root.Remove(target); err != nil && !errors.Is(err, os.ErrNotExist) {
			return confine(err)
		}
		return nil
	}
	stored := make([]storedProp, 0, len(props))
	for n, p := range props {
		stored = append(stored, storedProp{Space: n.Space, Local: n.Local, Lang: p.Lang, XML: string(p.InnerXML)})
	}
	// A slice of structs of strings always marshals.
	data, _ := json.Marshal(stored)
	dir := filepath.Dir(target)
	if err := d.root.Mkdir(dir, 0o777); err != nil && !errors.Is(err, os.ErrExist) {
		return confine(err)
	}
	var suffix [8]byte
	_, _ = rand.Read(suffix[:])
	tmp := filepath.Join(dir, propsDir+"-tmp-"+hex.EncodeToString(suffix[:]))
	if err := d.root.WriteFile(tmp, data, 0o666); err != nil {
		_ = d.root.Remove(tmp)
		return confine(err)
	}
	if err := d.root.Rename(tmp, target); err != nil {
		_ = d.root.Remove(tmp)
		return confine(err)
	}
	return nil
}

// patchProps applies a PROPPATCH to the resource at rel, all of it or none.
func (d *Dir) patchProps(rel string, patches []Proppatch) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	props, err := d.readProps(rel)
	if err != nil {
		return err
	}
	var mtime time.Time
	for _, patch := range patches {
		for _, p := range patch.Props {
			if patch.Remove {
				delete(props, p.XMLName)
				continue
			}
			p.InnerXML = append([]byte(nil), p.InnerXML...)
			props[p.XMLName] = p
			if p.XMLName == win32LastModified {
				if t, ok := parseWin32Time(string(p.InnerXML)); ok {
					mtime = t
				}
			}
		}
	}
	if err := d.writeProps(rel, props); err != nil {
		return err
	}
	if !mtime.IsZero() {
		// As other servers do, so that the file keeps the time the client
		// had for it; a failure leaves the property set all the same.
		_ = d.root.Chtimes(rel, time.Time{}, mtime)
	}
	return nil
}

// win32LastModified is the property Windows' WebDAV client sets to the
// modification time a file had on the client.
var win32LastModified = xml.Name{Space: "urn:schemas-microsoft-com:", Local: "Win32LastModifiedTime"}

// parseWin32Time parses the time Windows sends, an HTTP date, or one in
// RFC 1123 or RFC 3339 form as other clients do.
func parseWin32Time(v string) (time.Time, bool) {
	v = strings.TrimSpace(v)
	if t, err := stdhttp.ParseTime(v); err == nil {
		return t, true
	}
	for _, layout := range []string{time.RFC1123, time.RFC1123Z, time.RFC3339Nano} {
		if t, err := time.Parse(layout, v); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// dropProps removes the sidecar file of the resource at rel, if any.
func (d *Dir) dropProps(rel string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	_ = d.root.Remove(propsPath(rel))
}

// moveProps moves the sidecar file of a resource renamed from oldRel to
// newRel. When the old one has none, the new one's is left as it is if
// replaced says a resource was there, so that a file renamed over another, as
// an upload written to a temporary file is, keeps the properties of the one
// it replaces; with nothing replaced, a sidecar file there is a crash's
// leftover and is removed. A collection's members keep
// theirs, which are inside it. A failure loses the properties, not the
// rename.
func (d *Dir) moveProps(oldRel, newRel string, replaced bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	from := propsPath(oldRel)
	to := propsPath(newRel)
	if _, err := d.root.Lstat(from); err != nil {
		if !replaced {
			// No resource was at newRel: a sidecar file there is left by a
			// crash, and is not the new resource's.
			_ = d.root.Remove(to)
		}
		return
	}
	if err := d.root.Mkdir(filepath.Dir(to), 0o777); err != nil && !errors.Is(err, os.ErrExist) {
		_ = d.root.Remove(from)
		return
	}
	if err := d.root.Rename(from, to); err != nil {
		_ = d.root.Remove(from)
	}
}

// deadProps lets the Handler read a resource's dead properties without
// opening it.
func (d *Dir) deadProps(name string) (map[xml.Name]Property, error) {
	p, err := d.rel(name)
	if err != nil {
		return nil, err
	}
	return d.readProps(p)
}

// dirFile is an open file of a Dir: an *os.File whose listings leave out the
// sidecar property directories, and which keeps dead properties.
type dirFile struct {
	*os.File
	d   *Dir
	rel string
	// written is set for a file opened to write, whose Close gives it a
	// modification time of its own (see Dir.stampWrite).
	written bool
}

func (f *dirFile) Close() error {
	err := f.File.Close()
	if err == nil && f.written {
		f.d.stampWrite(f.rel)
	}
	return err
}

func (f *dirFile) child(name string) string {
	if f.rel == "." {
		return name
	}
	return filepath.Join(f.rel, name)
}

func (f *dirFile) Readdir(count int) ([]os.FileInfo, error) {
	for {
		infos, err := f.File.Readdir(count)
		kept := infos[:0]
		for _, info := range infos {
			if !isPropsElem(info.Name()) {
				kept = append(kept, f.d.info(f.child(info.Name()), info))
			}
		}
		// With a count, a batch of nothing but reserved names is not the end.
		if len(kept) > 0 || err != nil || count <= 0 || len(infos) == 0 {
			return kept, err
		}
	}
}

func (f *dirFile) ReadDir(count int) ([]fs.DirEntry, error) {
	for {
		entries, err := f.File.ReadDir(count)
		kept := entries[:0]
		for _, e := range entries {
			if !isPropsElem(e.Name()) {
				kept = append(kept, e)
			}
		}
		if len(kept) > 0 || err != nil || count <= 0 || len(entries) == 0 {
			return kept, err
		}
	}
}

func (f *dirFile) Readdirnames(count int) ([]string, error) {
	for {
		names, err := f.File.Readdirnames(count)
		kept := names[:0]
		for _, n := range names {
			if !isPropsElem(n) {
				kept = append(kept, n)
			}
		}
		if len(kept) > 0 || err != nil || count <= 0 || len(names) == 0 {
			return kept, err
		}
	}
}

func (f *dirFile) Stat() (os.FileInfo, error) {
	info, err := f.File.Stat()
	if err != nil {
		return nil, err
	}
	return f.d.info(f.rel, info), nil
}

func (f *dirFile) DeadProps() (map[xml.Name]Property, error) {
	return f.d.readProps(f.rel)
}

func (f *dirFile) Patch(patches []Proppatch) error {
	return f.d.patchProps(f.rel, patches)
}
