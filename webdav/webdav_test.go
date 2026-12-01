//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"bufio"
	"bytes"
	"encoding/xml"
	"io"
	"net"
	stdhttp "net/http"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	fib "github.com/lesismal/fib"
	fibhttp "github.com/lesismal/fib/http"
)

// testTimeout bounds every request a test sends.
const testTimeout = 10 * time.Second

// serve serves handler with config until the test ends, and returns its
// base URL.
//
// In the run of the tests with offloading (see TestMain), a *Handler with no
// Offload is given a pool of its own.
func serve(t testing.TB, handler fibhttp.Handler, config fibhttp.Config) string {
	t.Helper()
	if h, ok := handler.(*Handler); ok && testOffload && h.Offload == nil {
		h.Offload = newTestPool(t, 4).offload
	}
	engine, err := fib.New(fib.DefaultConfig(), fib.Binding{Addr: "127.0.0.1:0", Handler: fibhttp.NewHandlerWithConfig(config, handler)})
	if err != nil {
		t.Fatal(err)
	}
	addr, err := engine.LocalAddr()
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- engine.Run() }()
	t.Cleanup(func() {
		engine.Stop()
		select {
		case <-done:
		case <-time.After(testTimeout):
			t.Error("engine did not stop")
		}
		_ = engine.Close()
	})
	return "http://" + addr.String()
}

// client sends requests to a served handler over one protocol.
type client struct {
	t    testing.TB
	base string
	c    *stdhttp.Client
}

func newClient(t testing.TB, base string, h2 bool) *client {
	var p stdhttp.Protocols
	if h2 {
		p.SetUnencryptedHTTP2(true)
	} else {
		p.SetHTTP1(true)
	}
	tr := &stdhttp.Transport{Protocols: &p, DisableCompression: true}
	t.Cleanup(tr.CloseIdleConnections)
	return &client{t: t, base: base, c: &stdhttp.Client{
		Transport:     tr,
		Timeout:       testTimeout,
		CheckRedirect: func(*stdhttp.Request, []*stdhttp.Request) error { return stdhttp.ErrUseLastResponse },
	}}
}

// do sends a request and returns its response with the body read.
func (c *client) do(method, target string, header map[string]string, body string) (*stdhttp.Response, string) {
	c.t.Helper()
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	req, err := stdhttp.NewRequest(method, c.base+target, r)
	if err != nil {
		c.t.Fatal(err)
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := c.c.Do(req)
	if err != nil {
		c.t.Fatalf("%s %s: %v", method, target, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		c.t.Fatalf("%s %s: reading body: %v", method, target, err)
	}
	return resp, string(data)
}

// expect sends a request and checks its status.
func (c *client) expect(status int, method, target string, header map[string]string, body string) (*stdhttp.Response, string) {
	c.t.Helper()
	resp, data := c.do(method, target, header, body)
	if resp.StatusCode != status {
		c.t.Fatalf("%s %s: status %d, want %d; body %q", method, target, resp.StatusCode, status, data)
	}
	return resp, data
}

// setup serves a MemFS over HTTP/1.1.
func setup(t *testing.T) (*client, *Handler) {
	h := &Handler{FileSystem: NewMemFS()}
	return newClient(t, serve(t, h, fibhttp.DefaultConfig()), false), h
}

// forProtocols runs test over HTTP/1.1 and HTTP/2, each with a MemFS of its
// own.
func forProtocols(t *testing.T, test func(t *testing.T, c *client)) {
	for _, h2 := range []bool{false, true} {
		name := "HTTP1"
		if h2 {
			name = "HTTP2"
		}
		t.Run(name, func(t *testing.T) {
			h := &Handler{FileSystem: NewMemFS()}
			test(t, newClient(t, serve(t, h, fibhttp.DefaultConfig()), h2))
		})
	}
}

// The Multi-Status body, as a client reads it.
type msXML struct {
	XMLName   xml.Name  `xml:"DAV: multistatus"`
	Responses []respXML `xml:"DAV: response"`
}

type respXML struct {
	Href      string        `xml:"DAV: href"`
	Status    string        `xml:"DAV: status"`
	Propstats []propstatXML `xml:"DAV: propstat"`
}

type propstatXML struct {
	Prop struct {
		Props []anyXML `xml:",any"`
	} `xml:"DAV: prop"`
	Status string `xml:"DAV: status"`
}

type anyXML struct {
	XMLName xml.Name
	Lang    string `xml:"http://www.w3.org/XML/1998/namespace lang,attr"`
	Inner   string `xml:",innerxml"`
}

func parseMS(t testing.TB, body string) msXML {
	t.Helper()
	var ms msXML
	if err := xml.Unmarshal([]byte(body), &ms); err != nil {
		t.Fatalf("multistatus %q: %v", body, err)
	}
	return ms
}

// prop finds a property of a response with the status it was given.
func (r respXML) prop(space, local string) (anyXML, string, bool) {
	for _, ps := range r.Propstats {
		for _, p := range ps.Prop.Props {
			if p.XMLName.Space == space && p.XMLName.Local == local {
				return p, ps.Status, true
			}
		}
	}
	return anyXML{}, "", false
}

func (m msXML) hrefs() []string {
	var hrefs []string
	for _, r := range m.Responses {
		hrefs = append(hrefs, r.Href)
	}
	sort.Strings(hrefs)
	return hrefs
}

func TestOptions(t *testing.T) {
	c, _ := setup(t)
	resp, _ := c.expect(200, "OPTIONS", "/", nil, "")
	if got := resp.Header.Get("Dav"); got != "1, 2" {
		t.Fatalf("DAV header %q", got)
	}
	if allow := resp.Header.Get("Allow"); !strings.Contains(allow, "PROPFIND") || !strings.Contains(allow, "LOCK") {
		t.Fatalf("Allow %q", allow)
	}
	resp, _ = c.expect(200, "OPTIONS", "/missing", nil, "")
	if allow := resp.Header.Get("Allow"); strings.Contains(allow, "PROPFIND") || !strings.Contains(allow, "MKCOL") {
		t.Fatalf("Allow of a missing resource %q", allow)
	}
	c.expect(405, "BREW", "/", nil, "")
}

func TestPutGetDelete(t *testing.T) {
	forProtocols(t, func(t *testing.T, c *client) {
		resp, _ := c.expect(201, "PUT", "/a.txt", nil, "hello")
		if resp.Header.Get("Etag") == "" {
			t.Fatal("PUT answered no ETag")
		}
		c.expect(204, "PUT", "/a.txt", nil, "hello, world")
		resp, body := c.expect(200, "GET", "/a.txt", nil, "")
		if body != "hello, world" {
			t.Fatalf("GET %q", body)
		}
		if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
			t.Fatalf("Content-Type %q", ct)
		}
		etag := resp.Header.Get("Etag")
		c.expect(304, "GET", "/a.txt", map[string]string{"If-None-Match": etag}, "")
		_, body = c.expect(206, "GET", "/a.txt", map[string]string{"Range": "bytes=7-"}, "")
		if body != "world" {
			t.Fatalf("range %q", body)
		}
		resp, body = c.expect(200, "HEAD", "/a.txt", nil, "")
		if body != "" || resp.ContentLength != 12 {
			t.Fatalf("HEAD body %q length %d", body, resp.ContentLength)
		}
		c.expect(409, "PUT", "/no/such/dir.txt", nil, "x")
		c.expect(400, "PUT", "/a.txt", map[string]string{"Content-Range": "bytes 0-1/2"}, "xx")
		c.expect(204, "DELETE", "/a.txt", nil, "")
		c.expect(404, "GET", "/a.txt", nil, "")
		c.expect(404, "DELETE", "/a.txt", nil, "")
		c.expect(201, "PUT", "/empty", nil, "")
		_, body = c.expect(200, "GET", "/empty", nil, "")
		if body != "" {
			t.Fatalf("empty file %q", body)
		}
	})
}

func TestMkcolAndListing(t *testing.T) {
	c, _ := setup(t)
	c.expect(201, "MKCOL", "/d", nil, "")
	c.expect(405, "MKCOL", "/d", nil, "")
	c.expect(409, "MKCOL", "/x/y", nil, "")
	c.expect(415, "MKCOL", "/e", map[string]string{"Content-Type": "text/xml"}, "<x/>")
	c.expect(201, "PUT", "/d/a <b>.txt", nil, "a")
	c.expect(405, "PUT", "/d", nil, "x")
	c.expect(409, "MKCOL", "/d/a <b>.txt/sub", nil, "")
	_, body := c.expect(200, "GET", "/d/", nil, "")
	if !strings.Contains(body, "a &lt;b&gt;.txt") || !strings.Contains(body, `href="a%20%3Cb%3E.txt"`) {
		t.Fatalf("listing %q", body)
	}
	c.expect(400, "DELETE", "/d", map[string]string{"Depth": "0"}, "")
	c.expect(204, "DELETE", "/d", nil, "")
	c.expect(404, "PROPFIND", "/d/a <b>.txt", nil, "")
	c.expect(403, "DELETE", "/", nil, "")
}

func TestCopyMove(t *testing.T) {
	forProtocols(t, func(t *testing.T, c *client) {
		c.expect(201, "MKCOL", "/src", nil, "")
		c.expect(201, "MKCOL", "/src/sub", nil, "")
		c.expect(201, "PUT", "/src/a", nil, "A")
		c.expect(201, "PUT", "/src/sub/b", nil, "B")
		c.expect(207, "PROPPATCH", "/src/a", nil, propSet(`<x:color xmlns:x="urn:x">red</x:color>`))

		c.expect(201, "COPY", "/src", map[string]string{"Destination": c.base + "/dst"}, "")
		_, body := c.expect(200, "GET", "/dst/sub/b", nil, "")
		if body != "B" {
			t.Fatalf("copied file %q", body)
		}
		ms := parseMS(t, c.expectProp("/dst/a", `<x:color xmlns:x="urn:x"/>`))
		if p, status, ok := ms.Responses[0].prop("urn:x", "color"); !ok || p.Inner != "red" || !strings.Contains(status, "200") {
			t.Fatalf("dead property not copied: %+v %q", p, status)
		}

		c.expect(412, "COPY", "/src", map[string]string{"Destination": "/dst", "Overwrite": "F"}, "")
		c.expect(204, "COPY", "/src", map[string]string{"Destination": "/dst", "Depth": "0"}, "")
		c.expect(404, "GET", "/dst/a", nil, "")
		c.expect(400, "COPY", "/src", map[string]string{"Destination": "/dst2", "Depth": "1"}, "")
		c.expect(403, "COPY", "/src", map[string]string{"Destination": "/src/sub/deeper"}, "")
		c.expect(403, "COPY", "/src", map[string]string{"Destination": "/src"}, "")
		c.expect(409, "COPY", "/src", map[string]string{"Destination": "/no/where"}, "")
		c.expect(502, "COPY", "/src", map[string]string{"Destination": "http://elsewhere.example/dst"}, "")
		c.expect(400, "COPY", "/src", nil, "")

		c.expect(201, "MOVE", "/src", map[string]string{"Destination": "/moved"}, "")
		c.expect(404, "GET", "/src/a", nil, "")
		_, body = c.expect(200, "GET", "/moved/a", nil, "")
		if body != "A" {
			t.Fatalf("moved file %q", body)
		}
		c.expect(204, "MOVE", "/moved/a", map[string]string{"Destination": "/moved/sub/b"}, "")
		_, body = c.expect(200, "GET", "/moved/sub/b", nil, "")
		if body != "A" {
			t.Fatalf("overwritten file %q", body)
		}
		c.expect(400, "MOVE", "/moved", map[string]string{"Destination": "/m2", "Depth": "0"}, "")
	})
}

// expectProp sends a PROPFIND of Depth 0 for the given props.
func (c *client) expectProp(target, props string) string {
	c.t.Helper()
	_, body := c.expect(207, "PROPFIND", target, map[string]string{"Depth": "0"},
		`<?xml version="1.0"?><D:propfind xmlns:D="DAV:"><D:prop>`+props+`</D:prop></D:propfind>`)
	return body
}

func propSet(props string) string {
	return `<?xml version="1.0" encoding="utf-8"?><D:propertyupdate xmlns:D="DAV:"><D:set><D:prop>` + props + `</D:prop></D:set></D:propertyupdate>`
}

func TestPropfind(t *testing.T) {
	forProtocols(t, func(t *testing.T, c *client) {
		c.expect(201, "MKCOL", "/d", nil, "")
		c.expect(201, "MKCOL", "/d/e", nil, "")
		c.expect(201, "PUT", "/d/f.html", nil, "<p>hi</p>")
		c.expect(201, "PUT", "/d/e/g", nil, "g")

		for _, tc := range []struct {
			depth string
			hrefs []string
		}{
			{"0", []string{"/d/"}},
			{"1", []string{"/d/", "/d/e/", "/d/f.html"}},
		} {
			header := map[string]string{}
			if tc.depth != "" {
				header["Depth"] = tc.depth
			}
			resp, body := c.expect(207, "PROPFIND", "/d", header, "")
			if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "xml") {
				t.Fatalf("Content-Type %q", ct)
			}
			if got := parseMS(t, body).hrefs(); strings.Join(got, " ") != strings.Join(tc.hrefs, " ") {
				t.Fatalf("Depth %q: hrefs %v, want %v", tc.depth, got, tc.hrefs)
			}
		}
		c.expect(400, "PROPFIND", "/d", map[string]string{"Depth": "2"}, "")
		// Depth infinity, asked for or by default, is refused unless the
		// Handler allows it.
		for _, header := range []map[string]string{{"Depth": "infinity"}, nil} {
			_, body := c.expect(403, "PROPFIND", "/d", header, "")
			if !strings.Contains(body, "propfind-finite-depth") {
				t.Fatalf("Depth infinity refused with %q", body)
			}
		}

		// allprop
		_, body := c.expect(207, "PROPFIND", "/d/f.html", map[string]string{"Depth": "0"},
			`<D:propfind xmlns:D="DAV:"><D:allprop/></D:propfind>`)
		r := parseMS(t, body).Responses[0]
		for local, want := range map[string]string{"getcontentlength": "9", "getcontenttype": "text/html; charset=utf-8", "displayname": "f.html"} {
			if p, _, ok := r.prop("DAV:", local); !ok || p.Inner != want {
				t.Fatalf("%s = %q, want %q", local, p.Inner, want)
			}
		}
		for _, local := range []string{"getetag", "getlastmodified", "resourcetype", "supportedlock", "lockdiscovery"} {
			if _, _, ok := r.prop("DAV:", local); !ok {
				t.Fatalf("allprop has no %s: %s", local, body)
			}
		}
		_, body = c.expect(207, "PROPFIND", "/d", map[string]string{"Depth": "0"}, "")
		r = parseMS(t, body).Responses[0]
		if p, _, _ := r.prop("DAV:", "resourcetype"); !strings.Contains(p.Inner, "collection") {
			t.Fatalf("collection resourcetype %q", p.Inner)
		}
		if _, _, ok := r.prop("DAV:", "getcontentlength"); ok {
			t.Fatal("a collection has a getcontentlength")
		}

		// propname
		_, body = c.expect(207, "PROPFIND", "/d/f.html", map[string]string{"Depth": "0"},
			`<D:propfind xmlns:D="DAV:"><D:propname/></D:propfind>`)
		p, _, ok := parseMS(t, body).Responses[0].prop("DAV:", "getcontentlength")
		if !ok || p.Inner != "" {
			t.Fatalf("propname getcontentlength %+v", p)
		}

		// prop, with one property missing
		r = parseMS(t, c.expectProp("/d/f.html", `<D:getcontentlength/><z:nope xmlns:z="urn:z"/>`)).Responses[0]
		if _, status, ok := r.prop("DAV:", "getcontentlength"); !ok || !strings.Contains(status, "200 OK") {
			t.Fatalf("getcontentlength status %q", status)
		}
		if _, status, ok := r.prop("urn:z", "nope"); !ok || !strings.Contains(status, "404 Not Found") {
			t.Fatalf("missing property status %q", status)
		}

		depth1 := map[string]string{"Depth": "1"}
		c.expect(400, "PROPFIND", "/d", depth1, `<D:propfind xmlns:D="DAV:"><D:prop>`)
		c.expect(400, "PROPFIND", "/d", depth1, `<D:propfind xmlns:D="DAV:"/>`)
		c.expect(400, "PROPFIND", "/d", depth1, `<propfind/>`)
		c.expect(400, "PROPFIND", "/d", depth1, `<D:propfind xmlns:D="DAV:"><D:prop><bar:foo xmlns:bar=""/></D:prop></D:propfind>`)
		c.expect(404, "PROPFIND", "/nothing", nil, "")
	})
}

func TestPropfindEscapesHrefs(t *testing.T) {
	c, _ := setup(t)
	c.expect(201, "PUT", "/a%20b&c%25.txt", nil, "x")
	c.expect(201, "PUT", "/中文", nil, "x")
	_, body := c.expect(207, "PROPFIND", "/", map[string]string{"Depth": "1"}, "")
	got := parseMS(t, body).hrefs()
	want := []string{"/", "/%E4%B8%AD%E6%96%87", "/a%20b&c%25.txt"}
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("hrefs %v, want %v", got, want)
	}
}

func TestProppatch(t *testing.T) {
	c, _ := setup(t)
	c.expect(201, "PUT", "/f", nil, "x")
	_, body := c.expect(207, "PROPPATCH", "/f", nil, `<?xml version="1.0"?>
<D:propertyupdate xmlns:D="DAV:" xmlns:x="urn:x" xmlns:y="urn:y">
  <D:set><D:prop>
    <x:author xml:lang="en"><y:name y:kind="nick">Ann &amp; Bo</y:name></x:author>
    <x:empty/>
  </D:prop></D:set>
</D:propertyupdate>`)
	r := parseMS(t, body).Responses[0]
	if _, status, ok := r.prop("urn:x", "author"); !ok || !strings.Contains(status, "200") {
		t.Fatalf("PROPPATCH status %q: %s", status, body)
	}

	// The value keeps its namespaces when written back.
	body = c.expectProp("/f", `<x:author xmlns:x="urn:x"/><x:empty xmlns:x="urn:x"/>`)
	r = parseMS(t, body).Responses[0]
	p, _, ok := r.prop("urn:x", "author")
	if !ok || p.Lang != "en" {
		t.Fatalf("author %+v in %s", p, body)
	}
	var name struct {
		XMLName xml.Name
		Kind    string `xml:"urn:y kind,attr"`
		Text    string `xml:",chardata"`
	}
	if err := xml.Unmarshal([]byte(p.Inner), &name); err != nil {
		t.Fatal(err)
	}
	if name.XMLName.Space != "urn:y" || name.XMLName.Local != "name" || name.Kind != "nick" || name.Text != "Ann & Bo" {
		t.Fatalf("value %+v from %q", name, p.Inner)
	}
	if _, status, ok := r.prop("urn:x", "empty"); !ok || !strings.Contains(status, "200") {
		t.Fatalf("empty property status %q", status)
	}

	// allprop lists dead properties too.
	_, body = c.expect(207, "PROPFIND", "/f", map[string]string{"Depth": "0"}, "")
	if _, _, ok := parseMS(t, body).Responses[0].prop("urn:x", "author"); !ok {
		t.Fatalf("allprop without the dead property: %s", body)
	}

	// A protected property fails the whole request: 403 for it, 424 for
	// the rest, and nothing changes.
	_, body = c.expect(207, "PROPPATCH", "/f", nil, `<D:propertyupdate xmlns:D="DAV:"><D:set><D:prop><D:getetag>x</D:getetag><z:new xmlns:z="urn:z">1</z:new></D:prop></D:set></D:propertyupdate>`)
	r = parseMS(t, body).Responses[0]
	if _, status, _ := r.prop("DAV:", "getetag"); !strings.Contains(status, "403") {
		t.Fatalf("protected property status %q", status)
	}
	if _, status, _ := r.prop("urn:z", "new"); !strings.Contains(status, "424") {
		t.Fatalf("dependent property status %q", status)
	}
	r = parseMS(t, c.expectProp("/f", `<z:new xmlns:z="urn:z"/>`)).Responses[0]
	if _, status, _ := r.prop("urn:z", "new"); !strings.Contains(status, "404") {
		t.Fatalf("property set despite the failure: %q", status)
	}

	// remove
	c.expect(207, "PROPPATCH", "/f", nil, `<D:propertyupdate xmlns:D="DAV:"><D:remove><D:prop><x:author xmlns:x="urn:x"/></D:prop></D:remove></D:propertyupdate>`)
	r = parseMS(t, c.expectProp("/f", `<x:author xmlns:x="urn:x"/>`)).Responses[0]
	if _, status, _ := r.prop("urn:x", "author"); !strings.Contains(status, "404") {
		t.Fatalf("removed property status %q", status)
	}

	c.expect(400, "PROPPATCH", "/f", nil, `<D:propertyupdate xmlns:D="DAV:"/>`)
	c.expect(400, "PROPPATCH", "/f", nil, `not xml`)
	c.expect(404, "PROPPATCH", "/nothing", nil, propSet(`<x:a xmlns:x="urn:x">1</x:a>`))
}

func TestLocking(t *testing.T) {
	forProtocols(t, func(t *testing.T, c *client) {
		const exclusive = `<?xml version="1.0"?><D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype><D:owner><D:href>http://example.com/ann</D:href></D:owner></D:lockinfo>`
		const shared = `<D:lockinfo xmlns:D="DAV:"><D:lockscope><D:shared/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`

		// A LOCK of an unmapped URL creates an empty resource.
		resp, body := c.expect(201, "LOCK", "/f", map[string]string{"Timeout": "Second-600"}, exclusive)
		token := resp.Header.Get("Lock-Token")
		if !strings.HasPrefix(token, "<urn:uuid:") || !strings.Contains(body, "Second-600") ||
			!strings.Contains(body, "http://example.com/ann") || !strings.Contains(body, "<D:lockroot><D:href>/f</D:href>") {
			t.Fatalf("LOCK token %q body %s", token, body)
		}
		c.expect(200, "GET", "/f", nil, "")

		// Without the token, the resource cannot be changed.
		c.expect(423, "PUT", "/f", nil, "x")
		c.expect(423, "DELETE", "/f", nil, "")
		c.expect(423, "MOVE", "/f", map[string]string{"Destination": "/g"}, "")
		c.expect(423, "PROPPATCH", "/f", nil, propSet(`<x:a xmlns:x="urn:x">1</x:a>`))
		c.expect(423, "LOCK", "/f", nil, exclusive)
		c.expect(423, "LOCK", "/f", nil, shared)
		c.expect(201, "COPY", "/f", map[string]string{"Destination": "/copy"}, "")
		c.expect(423, "COPY", "/copy", map[string]string{"Destination": "/f"}, "")

		// With it, it can.
		withToken := map[string]string{"If": "(" + token + ")"}
		c.expect(204, "PUT", "/f", withToken, "x")
		c.expect(207, "PROPPATCH", "/f", withToken, propSet(`<x:a xmlns:x="urn:x">1</x:a>`))
		tagged := map[string]string{"If": "<" + c.base + "/f> (" + token + ")"}
		c.expect(204, "PUT", "/f", tagged, "y")

		// An If header that does not hold fails, whatever the lock.
		c.expect(412, "PUT", "/f", map[string]string{"If": "(<urn:uuid:not-a-lock>)"}, "x")
		c.expect(412, "PUT", "/f", map[string]string{"If": "(" + token + ` ["wrong-etag"])`}, "x")
		c.expect(400, "PUT", "/f", map[string]string{"If": "(" + token}, "x")

		// The lock is discovered.
		r := parseMS(t, c.expectProp("/f", `<D:lockdiscovery/>`)).Responses[0]
		p, _, _ := r.prop("DAV:", "lockdiscovery")
		if !strings.Contains(p.Inner, token[1:len(token)-1]) || !strings.Contains(p.Inner, "exclusive") {
			t.Fatalf("lockdiscovery %q", p.Inner)
		}

		// A refresh: no body, the token in If.
		resp, body = c.expect(200, "LOCK", "/f", map[string]string{"If": "(" + token + ")", "Timeout": "Second-100"}, "")
		if resp.Header.Get("Lock-Token") != "" || !strings.Contains(body, "Second-100") {
			t.Fatalf("refresh header %q body %s", resp.Header.Get("Lock-Token"), body)
		}
		c.expect(412, "LOCK", "/f", nil, "")

		// UNLOCK
		c.expect(400, "UNLOCK", "/f", nil, "")
		c.expect(409, "UNLOCK", "/f", map[string]string{"Lock-Token": "<urn:uuid:nope>"}, "")
		c.expect(409, "UNLOCK", "/copy", map[string]string{"Lock-Token": token}, "")
		c.expect(204, "UNLOCK", "/f", map[string]string{"Lock-Token": token}, "")
		c.expect(204, "PUT", "/f", nil, "free")

		// Shared locks share; an exclusive one does not join them.
		resp, _ = c.expect(200, "LOCK", "/f", nil, shared)
		s1 := resp.Header.Get("Lock-Token")
		resp, _ = c.expect(200, "LOCK", "/f", nil, shared)
		s2 := resp.Header.Get("Lock-Token")
		c.expect(423, "LOCK", "/f", nil, exclusive)
		// Each shared lock's token must be submitted.
		c.expect(423, "PUT", "/f", map[string]string{"If": "(" + s1 + ")"}, "x")
		c.expect(204, "PUT", "/f", map[string]string{"If": "(" + s1 + ") (" + s2 + ")"}, "x")
		c.expect(204, "UNLOCK", "/f", map[string]string{"Lock-Token": s1}, "")
		c.expect(204, "UNLOCK", "/f", map[string]string{"Lock-Token": s2}, "")

		c.expect(400, "LOCK", "/f", map[string]string{"Depth": "1"}, exclusive)
		c.expect(400, "LOCK", "/f", nil, `<D:lockinfo xmlns:D="DAV:"><D:locktype><D:write/></D:locktype></D:lockinfo>`)
		c.expect(409, "LOCK", "/no/such", nil, exclusive)
	})
}

func TestCollectionLocks(t *testing.T) {
	c, _ := setup(t)
	const exclusive = `<D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`
	c.expect(201, "MKCOL", "/deep", nil, "")
	c.expect(201, "MKCOL", "/deep/sub", nil, "")
	c.expect(201, "PUT", "/deep/sub/f", nil, "x")
	c.expect(201, "MKCOL", "/flat", nil, "")
	c.expect(201, "PUT", "/flat/f", nil, "x")

	// Depth infinity covers everything below, what is created later too.
	resp, _ := c.expect(200, "LOCK", "/deep", nil, exclusive)
	deep := resp.Header.Get("Lock-Token")
	c.expect(423, "PUT", "/deep/sub/f", nil, "y")
	c.expect(423, "PUT", "/deep/sub/new", nil, "y")
	c.expect(423, "MKCOL", "/deep/sub/dir", nil, "")
	c.expect(423, "LOCK", "/deep/sub/f", nil, exclusive)
	c.expect(201, "PUT", "/deep/sub/new", map[string]string{"If": "(" + deep + ")"}, "y")
	r := parseMS(t, c.expectProp("/deep/sub/new", `<D:lockdiscovery/>`)).Responses[0]
	if p, _, _ := r.prop("DAV:", "lockdiscovery"); !strings.Contains(p.Inner, "<D:href>/deep</D:href>") {
		t.Fatalf("inherited lockdiscovery %q", p.Inner)
	}

	// Depth 0 on a collection guards its membership, not its members.
	resp, _ = c.expect(200, "LOCK", "/flat", map[string]string{"Depth": "0"}, exclusive)
	flat := resp.Header.Get("Lock-Token")
	c.expect(204, "PUT", "/flat/f", nil, "y")
	c.expect(423, "PUT", "/flat/new", nil, "y")
	c.expect(423, "DELETE", "/flat/f", nil, "")
	c.expect(201, "LOCK", "/flat/other", nil, exclusive)

	// A locked collection below cannot be deleted or moved without its token.
	c.expect(423, "DELETE", "/deep", nil, "")
	c.expect(423, "MOVE", "/deep", map[string]string{"Destination": "/moved"}, "")
	c.expect(201, "MOVE", "/deep", map[string]string{"Destination": "/moved", "If": "(" + deep + ")"}, "")
	// The lock stays behind, and so is gone with the resource.
	c.expect(201, "PUT", "/moved/sub/f2", nil, "z")
	c.expect(409, "UNLOCK", "/moved", map[string]string{"Lock-Token": deep}, "")
	// An untagged list applies to /flat/f, which the depth-0 lock does not
	// cover; the token goes in a list tagged with the collection.
	c.expect(412, "DELETE", "/flat/f", map[string]string{"If": "(" + flat + ")"}, "")
	c.expect(204, "DELETE", "/flat/f", map[string]string{"If": "<" + c.base + "/flat> (" + flat + ")"}, "")
}

func TestIfHeader(t *testing.T) {
	c, _ := setup(t)
	resp, _ := c.expect(201, "PUT", "/f", nil, "x")
	etag := resp.Header.Get("Etag")
	c.expect(204, "PUT", "/f", map[string]string{"If": "([" + etag + "])"}, "y")
	c.expect(412, "PUT", "/f", map[string]string{"If": "([" + etag + "])"}, "z")
	c.expect(204, "PUT", "/f", map[string]string{"If": "(Not <DAV:no-lock>)"}, "z")
	c.expect(412, "PUT", "/f", map[string]string{"If": "(<DAV:no-lock>)"}, "z")
	c.expect(204, "PUT", "/f", map[string]string{"If": "(<DAV:no-lock>) (Not <DAV:no-lock>)"}, "z")
	c.expect(412, "GET", "/f", map[string]string{"If": "(<DAV:no-lock>)"}, "")
	c.expect(400, "PUT", "/f", map[string]string{"If": "garbage"}, "z")
}

func TestParseIf(t *testing.T) {
	lists, err := parseIf(`<http://h/a> (<urn:x> ["e1"]) (Not <DAV:no-lock>) <http://h/b> ([W/"e2"])`)
	if err != nil {
		t.Fatal(err)
	}
	if len(lists) != 3 || lists[0].resource != "http://h/a" || lists[1].resource != "http://h/a" || lists[2].resource != "http://h/b" {
		t.Fatalf("lists %+v", lists)
	}
	if c := lists[0].conditions; len(c) != 2 || c[0].token != "urn:x" || c[1].etag != `"e1"` {
		t.Fatalf("conditions %+v", c)
	}
	if c := lists[1].conditions[0]; !c.not || c.token != "DAV:no-lock" {
		t.Fatalf("Not condition %+v", c)
	}
	for _, bad := range []string{"", "()", "(Not)", "(<a>", "<r>", "(<a>) <r> (<b>)", "x", "(<a> foo)"} {
		if _, err := parseIf(bad); err == nil {
			t.Errorf("parseIf(%q) accepted", bad)
		}
	}
}

func TestMemLS(t *testing.T) {
	ls := NewMemLS()
	now := time.Unix(1000, 0)
	a, err := ls.Create(now, LockDetails{Root: "/a", Duration: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ls.Create(now, LockDetails{Root: "/a/b", Duration: time.Minute, Shared: true}); err != ErrLocked {
		t.Fatalf("lock below an exclusive depth-infinity lock: %v", err)
	}
	if _, err := ls.Create(now, LockDetails{Root: "/", ZeroDepth: true, Duration: time.Minute}); err != nil {
		t.Fatalf("depth-0 lock above: %v", err)
	}
	if _, err := ls.Create(now, LockDetails{Root: "/", Duration: time.Minute}); err != ErrLocked {
		t.Fatalf("depth-infinity lock above: %v", err)
	}
	if _, err := ls.Create(now, LockDetails{Root: "/ab", Duration: time.Minute}); err != nil {
		t.Fatalf("sibling with a common prefix: %v", err)
	}
	if got := ls.Lookup(now, "/a/b/c", false); len(got) != 1 || got[0].Token != a {
		t.Fatalf("Lookup below: %+v", got)
	}
	if got := ls.Lookup(now, "/", false); len(got) != 1 || got[0].Root != "/" {
		t.Fatalf("Lookup of the root: %+v", got)
	}
	if got := ls.Lookup(now, "/", true); len(got) != 3 {
		t.Fatalf("deep Lookup of the root: %+v", got)
	}

	// Expiry and refresh.
	later := now.Add(50 * time.Second)
	if l, err := ls.Refresh(later, a, time.Minute); err != nil || !l.Expires.Equal(later.Add(time.Minute)) {
		t.Fatalf("Refresh: %+v %v", l, err)
	}
	if got := ls.Lookup(now.Add(100*time.Second), "/a", false); len(got) != 1 {
		t.Fatalf("refreshed lock expired early: %+v", got)
	}
	if got := ls.Lookup(later.Add(time.Minute), "/a", false); len(got) != 0 {
		t.Fatalf("expired lock still live: %+v", got)
	}
	if err := ls.Unlock(later.Add(time.Minute), a); err != ErrNoSuchLock {
		t.Fatalf("Unlock of an expired lock: %v", err)
	}

	// Infinite locks do not expire.
	inf, _ := ls.Create(now, LockDetails{Root: "/inf", Duration: -1})
	if got := ls.Lookup(now.Add(1e6*time.Hour), "/inf", false); len(got) != 1 || got[0].Token != inf {
		t.Fatalf("infinite lock: %+v", got)
	}
}

func TestLockTimeout(t *testing.T) {
	for _, tc := range []struct {
		limit  time.Duration
		header string
		want   time.Duration
	}{
		{0, "", DefaultMaxLockTimeout},
		{0, "Infinite", DefaultMaxLockTimeout},
		{0, "Second-60", time.Minute},
		{0, "Second-99999999", DefaultMaxLockTimeout},
		{0, "bogus, Second-30", 30 * time.Second},
		{time.Minute, "Second-120", time.Minute},
		{-1, "", -1},
		{-1, "Infinite, Second-5", -1},
		{-1, "Second-5", 5 * time.Second},
	} {
		h := &Handler{MaxLockTimeout: tc.limit}
		req, _ := stdhttp.NewRequest("LOCK", "/", nil)
		req.Header.Set("Timeout", tc.header)
		if got := h.timeout(&fibhttp.Context{Request: req}); got != tc.want {
			t.Errorf("limit %v, Timeout %q: %v, want %v", tc.limit, tc.header, got, tc.want)
		}
	}
}

func TestPrefix(t *testing.T) {
	h := &Handler{Prefix: "/dav/", FileSystem: NewMemFS()}
	r := fibhttp.NewRouter()
	r.Mount("/dav", h)
	r.Get("/other", func(c *fibhttp.Context) { _ = c.Respond(200, "text/plain", []byte("other")) })
	c := newClient(t, serve(t, r, fibhttp.DefaultConfig()), false)
	c.expect(201, "PUT", "/dav/f", nil, "x")
	c.expect(201, "COPY", "/dav/f", map[string]string{"Destination": c.base + "/dav/g"}, "")
	c.expect(502, "COPY", "/dav/f", map[string]string{"Destination": "/elsewhere/g"}, "")
	_, body := c.expect(207, "PROPFIND", "/dav", map[string]string{"Depth": "1"}, "")
	if got := parseMS(t, body).hrefs(); strings.Join(got, " ") != "/dav/ /dav/f /dav/g" {
		t.Fatalf("hrefs %v", got)
	}
	_, body = c.expect(200, "GET", "/other", nil, "")
	if body != "other" {
		t.Fatalf("other route %q", body)
	}
	direct := newClient(t, serve(t, h, fibhttp.DefaultConfig()), false)
	direct.expect(404, "GET", "/f", nil, "")
	direct.expect(404, "GET", "/davf", nil, "")
}

// TestStreamedBodies serves with StreamRequestBody, so that PUT takes the
// body through OnBody, and the XML methods are bounded by MaxXMLBytes.
func TestStreamedBodies(t *testing.T) {
	config := fibhttp.DefaultConfig()
	config.StreamRequestBody = true
	h := &Handler{FileSystem: NewMemFS(), MaxXMLBytes: 1 << 10}
	for _, h2 := range []bool{false, true} {
		c := newClient(t, serve(t, h, config), h2)
		big := strings.Repeat("0123456789abcdef", 1<<16)
		c.expect(201, "PUT", "/big", nil, big)
		_, body := c.expect(200, "GET", "/big", nil, "")
		if body != big {
			t.Fatalf("h2=%v: streamed PUT stored %d bytes, want %d", h2, len(body), len(big))
		}
		c.expect(204, "DELETE", "/big", nil, "")
		c.expect(207, "PROPFIND", "/", map[string]string{"Depth": "0"}, `<D:propfind xmlns:D="DAV:"><D:allprop/></D:propfind>`)
		c.expect(413, "PROPFIND", "/", map[string]string{"Depth": "0"}, `<D:propfind xmlns:D="DAV:"><D:prop>`+strings.Repeat(`<D:getetag/>`, 200)+`</D:prop></D:propfind>`)
	}
}

func TestDir(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "root")
	if err := os.Mkdir(root, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base, "secret"), []byte("secret"), 0o644); err != nil {
		t.Fatal(err)
	}
	links := runtime.GOOS != "windows"
	if links {
		if err := os.Symlink("../secret", filepath.Join(root, "escape")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(base, filepath.Join(root, "escapedir")); err != nil {
			t.Fatal(err)
		}
	}
	dir, err := NewDir(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dir.Close() })
	c := newClient(t, serve(t, &Handler{FileSystem: dir, AllowPropfindInfinity: true}, fibhttp.DefaultConfig()), false)

	c.expect(201, "MKCOL", "/d", nil, "")
	c.expect(201, "PUT", "/d/f.txt", nil, "on disk")
	data, err := os.ReadFile(filepath.Join(root, "d", "f.txt"))
	if err != nil || string(data) != "on disk" {
		t.Fatalf("file on disk %q %v", data, err)
	}
	c.expect(201, "COPY", "/d", map[string]string{"Destination": "/e"}, "")
	c.expect(201, "MOVE", "/e/f.txt", map[string]string{"Destination": "/g.txt"}, "")
	_, body := c.expect(200, "GET", "/g.txt", nil, "")
	if body != "on disk" {
		t.Fatalf("moved file %q", body)
	}
	// Dir keeps dead properties (TestDirDeadProps has the rest).
	_, body = c.expect(207, "PROPPATCH", "/g.txt", nil, propSet(`<x:a xmlns:x="urn:x">1</x:a>`))
	if _, status, _ := parseMS(t, body).Responses[0].prop("urn:x", "a"); !strings.Contains(status, "200") {
		t.Fatalf("PROPPATCH on Dir: %s", body)
	}

	// Nothing outside the root is reached: not by "..", encoded or not,
	// nor by a symbolic link.
	for _, target := range []string{"/../secret", "/%2e%2e/secret", "/d/../../secret", "/..%2fsecret"} {
		resp, body := rawGet(t, c.base, target)
		if strings.Contains(body, "secret") && resp.StatusCode == 200 {
			t.Fatalf("GET %s escaped the root: %d %q", target, resp.StatusCode, body)
		}
	}
	if links {
		c.expect(403, "GET", "/escape", nil, "")
		c.expect(403, "PUT", "/escape", nil, "overwrite")
		c.expect(403, "PROPFIND", "/escapedir/secret", nil, "")
		// A listing of the root skips the links that lead out of it.
		_, body = c.expect(207, "PROPFIND", "/", map[string]string{"Depth": "infinity"}, "")
		for _, href := range parseMS(t, body).hrefs() {
			if strings.Contains(href, "escape") {
				t.Fatalf("PROPFIND listed %s", href)
			}
		}
		if data, _ := os.ReadFile(filepath.Join(base, "secret")); string(data) != "secret" {
			t.Fatalf("file outside the root changed: %q", data)
		}
	}
	c.expect(403, "DELETE", "/", nil, "")
	c.expect(403, "MOVE", "/", map[string]string{"Destination": "/x"}, "")

	if _, err := dir.Stat(t.Context(), "/a\x00b"); err != errInvalidName {
		t.Fatalf("NUL in a name: %v", err)
	}
	if info, err := dir.Stat(t.Context(), "/../../d"); err != nil || !info.IsDir() {
		t.Fatalf("\"..\" above the root is the root: %v", err)
	}
}

// rawGet sends a request target as it is, which net/http's client would
// clean, and reads the response.
func rawGet(t *testing.T, base, target string) (*stdhttp.Response, string) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", strings.TrimPrefix(base, "http://"), testTimeout)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(testTimeout))
	if _, err := io.WriteString(conn, "GET "+target+" HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	resp, err := stdhttp.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("GET %s: %v", target, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp, string(body)
}

func TestMemFS(t *testing.T) {
	fs := NewMemFS()
	ctx := t.Context()
	if err := fs.Mkdir(ctx, "/a", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := fs.Mkdir(ctx, "/a", 0o755); !os.IsExist(err) {
		t.Fatalf("Mkdir twice: %v", err)
	}
	if err := fs.Mkdir(ctx, "/x/y", 0o755); !os.IsNotExist(err) {
		t.Fatalf("Mkdir without a parent: %v", err)
	}
	f, err := fs.OpenFile(ctx, "/a/f", os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("hello world")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Seek(6, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("there")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	data, _ := io.ReadAll(f)
	if string(data) != "hello there" {
		t.Fatalf("content %q", data)
	}
	_ = f.Close()
	if _, err := f.Read(make([]byte, 1)); err != os.ErrClosed {
		t.Fatalf("read after close: %v", err)
	}
	if _, err := fs.OpenFile(ctx, "/a/f", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0); !os.IsExist(err) {
		t.Fatalf("O_EXCL: %v", err)
	}
	if _, err := fs.OpenFile(ctx, "/a", os.O_WRONLY, 0); err == nil {
		t.Fatal("a collection opened for writing")
	}
	ro, _ := fs.OpenFile(ctx, "/a/f", os.O_RDONLY, 0)
	if _, err := ro.Write([]byte("x")); err == nil {
		t.Fatal("write to a read-only file")
	}
	_ = ro.Close()
	if err := fs.Rename(ctx, "/a", "/a/b"); err == nil {
		t.Fatal("renamed into itself")
	}
	if err := fs.Rename(ctx, "/a", "/b"); err != nil {
		t.Fatal(err)
	}
	if _, err := fs.Stat(ctx, "/b/f"); err != nil {
		t.Fatal(err)
	}
	d, _ := fs.OpenFile(ctx, "/b", os.O_RDONLY, 0)
	if infos, err := d.Readdir(1); err != nil || len(infos) != 1 || infos[0].Name() != "f" {
		t.Fatalf("Readdir: %v %v", infos, err)
	}
	if _, err := d.Readdir(1); err != io.EOF {
		t.Fatalf("Readdir past the end: %v", err)
	}
	_ = d.Close()
	if err := fs.RemoveAll(ctx, "/"); err == nil {
		t.Fatal("removed the root")
	}
	if err := fs.RemoveAll(ctx, "/b"); err != nil {
		t.Fatal(err)
	}
	if err := fs.RemoveAll(ctx, "/b"); err != nil {
		t.Fatalf("RemoveAll of nothing: %v", err)
	}
}

func TestInnerXML(t *testing.T) {
	d := newDecoder([]byte(`<r xmlns="urn:d" xmlns:p="urn:p"><a p:x="1" y="2">t&lt;<p:b/></a><!-- c --><c xml:lang="fr"/></r>`))
	if _, err := d.Token(); err != nil {
		t.Fatal(err)
	}
	inner, err := innerXML(d)
	if err != nil {
		t.Fatal(err)
	}
	want := `<a xmlns="urn:d" xmlns:a0="urn:p" a0:x="1" y="2">t&lt;<b xmlns="urn:p"></b></a><c xmlns="urn:d" xml:lang="fr"></c>`
	if string(inner) != want {
		t.Fatalf("innerXML\n got %s\nwant %s", inner, want)
	}
	var b bytes.Buffer
	writeProperty(&b, Property{XMLName: xml.Name{Space: "urn:q", Local: "n"}, Lang: "en", InnerXML: inner}, false)
	if err := xml.Unmarshal(b.Bytes(), new(anyXML)); err != nil {
		t.Fatalf("written property %s: %v", b.Bytes(), err)
	}
}

// TestETagChangesOnEveryWrite checks that writes of one size in quick
// succession, within the clock's granularity where it is coarse, as on
// Windows, still get ETags of their own, so that an If or If-Match naming an
// old one fails.
func TestETagChangesOnEveryWrite(t *testing.T) {
	dir, err := NewDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dir.Close() })
	for name, fs := range map[string]FileSystem{"MemFS": NewMemFS(), "Dir": dir} {
		t.Run(name, func(t *testing.T) {
			c := newClient(t, serve(t, &Handler{FileSystem: fs}, fibhttp.DefaultConfig()), false)
			seen := map[string]bool{}
			for i := 0; i < 20; i++ {
				status := 204
				if i == 0 {
					status = 201
				}
				resp, _ := c.expect(status, "PUT", "/f", nil, string(rune('a'+i)))
				etag := resp.Header.Get("Etag")
				if seen[etag] {
					if name == "Dir" && runtime.GOOS == "windows" {
						t.Skip("Dir on Windows tells writes apart by modification time alone")
					}
					t.Fatalf("write %d: ETag %s again", i, etag)
				}
				seen[etag] = true
			}
		})
	}
}
