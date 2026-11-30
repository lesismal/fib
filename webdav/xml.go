//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	stdhttp "net/http"
	"strings"
)

const (
	nsDAV   = "DAV:"
	nsXML   = "http://www.w3.org/XML/1998/namespace"
	xmlHead = `<?xml version="1.0" encoding="utf-8"?>` + "\n"
)

var errBadXML = errors.New("webdav: malformed XML body")

func newDecoder(body []byte) *xml.Decoder {
	d := xml.NewDecoder(bytes.NewReader(body))
	d.CharsetReader = func(charset string, input io.Reader) (io.Reader, error) {
		switch strings.ToLower(charset) {
		case "utf-8", "utf8", "us-ascii", "ascii":
			return input, nil
		}
		return nil, fmt.Errorf("webdav: unsupported charset %q", charset)
	}
	return d
}

// token reads the next token, refusing a namespace prefix declared empty,
// which Namespaces in XML 1.0 forbids and encoding/xml lets through.
func token(d *xml.Decoder) (xml.Token, error) {
	tok, err := d.Token()
	if err != nil {
		return nil, errBadXML
	}
	if start, ok := tok.(xml.StartElement); ok {
		for _, a := range start.Attr {
			if a.Name.Space == "xmlns" && a.Value == "" {
				return nil, errBadXML
			}
		}
	}
	return tok, nil
}

// skip reads to the end of the element just started, as Decoder.Skip does,
// with token's checks.
func skip(d *xml.Decoder) error {
	for depth := 0; ; {
		tok, err := token(d)
		if err != nil {
			return err
		}
		switch tok.(type) {
		case xml.StartElement:
			depth++
		case xml.EndElement:
			if depth == 0 {
				return nil
			}
			depth--
		}
	}
}

// rootElement reads up to the document's root element and checks its name.
func rootElement(d *xml.Decoder, local string) error {
	for {
		tok, err := token(d)
		if err != nil {
			return err
		}
		if start, ok := tok.(xml.StartElement); ok {
			if start.Name.Space != nsDAV || start.Name.Local != local {
				return errBadXML
			}
			return nil
		}
	}
}

// children calls fn for each child element of the element being read, up to
// its end. fn must consume the child, to its end element.
func children(d *xml.Decoder, fn func(start xml.StartElement) error) error {
	for {
		tok, err := token(d)
		if err != nil {
			return err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if err := fn(t); err != nil {
				return err
			}
		case xml.EndElement:
			return nil
		}
	}
}

// propNames reads the names of a DAV:prop's children.
func propNames(d *xml.Decoder) ([]xml.Name, error) {
	var names []xml.Name
	err := children(d, func(start xml.StartElement) error {
		names = append(names, start.Name)
		return skip(d)
	})
	return names, err
}

// propfind is a PROPFIND request body.
type propfind struct {
	allprop  bool
	propname bool
	props    []xml.Name
	// dead is set when the request asks for a dead property, which reading
	// takes opening each resource.
	dead bool
}

// parsePropfind parses a PROPFIND body; an empty one asks for allprop.
func parsePropfind(body []byte) (propfind, error) {
	var pf propfind
	if len(bytes.TrimSpace(body)) == 0 {
		pf.allprop, pf.dead = true, true
		return pf, nil
	}
	d := newDecoder(body)
	if err := rootElement(d, "propfind"); err != nil {
		return pf, err
	}
	kinds := 0
	err := children(d, func(start xml.StartElement) error {
		if start.Name.Space != nsDAV {
			return skip(d)
		}
		switch start.Name.Local {
		case "allprop":
			pf.allprop = true
			kinds++
		case "propname":
			pf.propname = true
			kinds++
		case "prop":
			names, err := propNames(d)
			if err != nil {
				return err
			}
			pf.props = append(pf.props, names...)
			kinds++
			return nil
		case "include":
			// What include names comes with allprop anyway: every
			// property this server has.
		}
		return skip(d)
	})
	if err != nil {
		return pf, err
	}
	if kinds != 1 {
		return pf, errBadXML
	}
	pf.dead = pf.allprop || pf.propname
	for _, n := range pf.props {
		if !isLive(n) {
			pf.dead = true
			break
		}
	}
	return pf, nil
}

// parsePropertyupdate parses a PROPPATCH body.
func parsePropertyupdate(body []byte) ([]Proppatch, error) {
	d := newDecoder(body)
	if err := rootElement(d, "propertyupdate"); err != nil {
		return nil, err
	}
	var patches []Proppatch
	err := children(d, func(start xml.StartElement) error {
		if start.Name.Space != nsDAV || start.Name.Local != "set" && start.Name.Local != "remove" {
			return skip(d)
		}
		patch := Proppatch{Remove: start.Name.Local == "remove"}
		err := children(d, func(prop xml.StartElement) error {
			if prop.Name.Space != nsDAV || prop.Name.Local != "prop" {
				return skip(d)
			}
			return children(d, func(p xml.StartElement) error {
				property := Property{XMLName: p.Name}
				for _, a := range p.Attr {
					if a.Name.Space == nsXML && a.Name.Local == "lang" {
						property.Lang = a.Value
					}
				}
				if patch.Remove {
					patch.Props = append(patch.Props, property)
					return skip(d)
				}
				inner, err := innerXML(d)
				if err != nil {
					return err
				}
				property.InnerXML = inner
				patch.Props = append(patch.Props, property)
				return nil
			})
		})
		if err != nil {
			return err
		}
		if len(patch.Props) == 0 {
			return errBadXML
		}
		patches = append(patches, patch)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(patches) == 0 {
		return nil, errBadXML
	}
	return patches, nil
}

// lockInfo is a LOCK request body.
type lockInfo struct {
	shared bool
	owner  string
}

func parseLockInfo(body []byte) (lockInfo, error) {
	var li lockInfo
	d := newDecoder(body)
	if err := rootElement(d, "lockinfo"); err != nil {
		return li, err
	}
	scope, write := false, false
	err := children(d, func(start xml.StartElement) error {
		if start.Name.Space != nsDAV {
			return skip(d)
		}
		switch start.Name.Local {
		case "lockscope":
			return children(d, func(s xml.StartElement) error {
				if s.Name.Space == nsDAV && (s.Name.Local == "exclusive" || s.Name.Local == "shared") {
					li.shared = s.Name.Local == "shared"
					scope = true
				}
				return skip(d)
			})
		case "locktype":
			return children(d, func(s xml.StartElement) error {
				if s.Name.Space == nsDAV && s.Name.Local == "write" {
					write = true
				}
				return skip(d)
			})
		case "owner":
			inner, err := innerXML(d)
			if err != nil {
				return err
			}
			li.owner = string(inner)
			return nil
		}
		return skip(d)
	})
	if err != nil {
		return li, err
	}
	if !scope || !write {
		return li, errBadXML
	}
	return li, nil
}

// innerXML reads the content of the element just started, up to its end,
// and writes it again so that it stands on its own: every element declares
// its namespace as the default one, and every attribute in a namespace is
// given a prefix declared on its element. Comments, processing instructions
// and directives are dropped.
func innerXML(d *xml.Decoder) ([]byte, error) {
	var b bytes.Buffer
	depth := 0
	for {
		tok, err := token(d)
		if err != nil {
			return nil, err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			depth++
			b.WriteByte('<')
			b.WriteString(t.Name.Local)
			b.WriteString(` xmlns="`)
			escapeAttr(&b, t.Name.Space)
			b.WriteByte('"')
			n := 0
			for _, a := range t.Attr {
				switch {
				case a.Name.Space == "xmlns" || a.Name.Space == "" && a.Name.Local == "xmlns":
					continue
				case a.Name.Space == "":
					b.WriteString(" " + a.Name.Local + `="`)
				case a.Name.Space == nsXML:
					b.WriteString(" xml:" + a.Name.Local + `="`)
				default:
					prefix := fmt.Sprintf("a%d", n)
					n++
					b.WriteString(" xmlns:" + prefix + `="`)
					escapeAttr(&b, a.Name.Space)
					b.WriteString(`" ` + prefix + ":" + a.Name.Local + `="`)
				}
				escapeAttr(&b, a.Value)
				b.WriteByte('"')
			}
			b.WriteByte('>')
		case xml.EndElement:
			if depth == 0 {
				return b.Bytes(), nil
			}
			depth--
			b.WriteString("</" + t.Name.Local + ">")
		case xml.CharData:
			_ = xml.EscapeText(&b, t)
		}
	}
}

func escapeAttr(b *bytes.Buffer, s string) { _ = xml.EscapeText(b, []byte(s)) }

// multistatus builds a 207 Multi-Status body.
type multistatus struct {
	b bytes.Buffer
}

func newMultistatus() *multistatus {
	m := &multistatus{}
	m.b.WriteString(xmlHead + `<D:multistatus xmlns:D="DAV:">`)
	return m
}

// propstat is the properties of one status in a response.
type propstat struct {
	status int
	props  []Property
	// names writes the properties empty, as propname and failures do.
	names bool
}

// response adds a response for href with the given propstats.
func (m *multistatus) response(href string, stats []propstat) {
	m.b.WriteString("<D:response><D:href>")
	escapeAttr(&m.b, href)
	m.b.WriteString("</D:href>")
	for _, ps := range stats {
		if len(ps.props) == 0 {
			continue
		}
		m.b.WriteString("<D:propstat><D:prop>")
		for _, p := range ps.props {
			writeProperty(&m.b, p, ps.names)
		}
		m.b.WriteString("</D:prop>")
		writeStatus(&m.b, ps.status)
		m.b.WriteString("</D:propstat>")
	}
	m.b.WriteString("</D:response>")
}

// statusResponse adds a response that is a status alone.
func (m *multistatus) statusResponse(href string, status int) {
	m.b.WriteString("<D:response><D:href>")
	escapeAttr(&m.b, href)
	m.b.WriteString("</D:href>")
	writeStatus(&m.b, status)
	m.b.WriteString("</D:response>")
}

// errorResponse adds a response that is a status alone, with the
// precondition or postcondition element errElem ("propfind-finite-depth")
// when it is not empty, and desc as its responsedescription when that is not.
func (m *multistatus) errorResponse(href string, status int, errElem, desc string) {
	m.b.WriteString("<D:response><D:href>")
	escapeAttr(&m.b, href)
	m.b.WriteString("</D:href>")
	writeStatus(&m.b, status)
	if errElem != "" {
		m.b.WriteString("<D:error><D:" + errElem + "/></D:error>")
	}
	if desc != "" {
		m.b.WriteString("<D:responsedescription>")
		escapeAttr(&m.b, desc)
		m.b.WriteString("</D:responsedescription>")
	}
	m.b.WriteString("</D:response>")
}

func (m *multistatus) bytes() []byte {
	m.b.WriteString("</D:multistatus>")
	return m.b.Bytes()
}

func writeStatus(b *bytes.Buffer, status int) {
	fmt.Fprintf(b, "<D:status>HTTP/1.1 %d %s</D:status>", status, stdhttp.StatusText(status))
}

// writeProperty writes a property element; a DAV: one's InnerXML may use the
// D prefix, which the document declares.
func writeProperty(b *bytes.Buffer, p Property, empty bool) {
	var name string
	switch p.XMLName.Space {
	case nsDAV:
		name = "D:" + p.XMLName.Local
		b.WriteString("<" + name)
	case "":
		name = p.XMLName.Local
		b.WriteString("<" + name + ` xmlns=""`)
	default:
		name = "P:" + p.XMLName.Local
		b.WriteString("<" + name + ` xmlns:P="`)
		escapeAttr(b, p.XMLName.Space)
		b.WriteByte('"')
	}
	if p.Lang != "" && !empty {
		b.WriteString(` xml:lang="`)
		escapeAttr(b, p.Lang)
		b.WriteByte('"')
	}
	if empty || len(p.InnerXML) == 0 {
		b.WriteString("/>")
		return
	}
	b.WriteByte('>')
	b.Write(p.InnerXML)
	b.WriteString("</" + name + ">")
}
