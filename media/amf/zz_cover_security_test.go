package amf

import (
	"bytes"
	"errors"
	"testing"
)

// The sealed member names of an object's inline traits are claimed against
// the message's length like any container's elements: a count that fits in
// the bytes left, but not beside what the enclosing array already claimed,
// is refused before any name is read or the traits are kept.
func TestTraitsNamesClaimedAgainstTheMessage(t *testing.T) {
	const names = 10
	traits := func(outer uint32) []byte {
		b := []byte{marker3Array}
		b = append(b, u29(outer<<1|1)...) // dense array of outer elements
		b = append(b, 0x01)               // no associative part
		b = append(b, marker3Object)
		b = append(b, u29(names<<4|0x03)...) // inline object and traits, sealed names
		b = append(b, 0x01)                  // no class name
		return append(b, bytes.Repeat([]byte{0x01}, names)...)
	}

	// The array claims 10 elements of a 17-byte message, leaving room for
	// only 7 more: the 10 names fit in the 10 bytes left, yet are refused.
	msg := traits(10)
	d := decoder3{b: msg}
	if _, err := d.value(0); !errors.Is(err, ErrShort) {
		t.Fatalf("error %v, want ErrShort", err)
	}
	if want := len(msg) - names; d.off != want {
		t.Fatalf("decoder stopped at %d, want %d, before the names", d.off, want)
	}
	if len(d.traits) != 0 || d.elems != 10 {
		t.Fatalf("%d traits kept, %d elements claimed", len(d.traits), d.elems)
	}

	// An array of one element leaves room for the names, which are read
	// and kept; the message then ends before the members' values.
	msg = traits(1)
	d = decoder3{b: msg}
	if _, err := d.value(0); !errors.Is(err, ErrShort) {
		t.Fatalf("error %v, want ErrShort", err)
	}
	if d.off != len(msg) || len(d.traits) != 1 || len(d.traits[0].sealed) != names {
		t.Fatalf("decoder at %d of %d, %d traits", d.off, len(msg), len(d.traits))
	}
}
