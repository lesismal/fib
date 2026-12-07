package amf

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"runtime"
	"testing"
)

// allocBound is how many bytes a decode may allocate per byte of input. A
// valid message can decode to about 32 bytes of Go values per input byte (a
// one-byte value in a 32-byte Property), so the bound is generous; the
// nested containers below allocated about 1000 times their input before
// every count was claimed against the whole message.
const allocBound = 64

// allocated returns the bytes the heap allocated while f ran.
func allocated(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// nestedAMF0 is depth strict arrays nested in each other, each counting n
// elements, followed by n nulls: every count fits in the bytes left.
func nestedAMF0(depth, n int) []byte {
	var b []byte
	for range depth {
		b = append(b, MarkerStrictArray)
		b = binary.BigEndian.AppendUint32(b, uint32(n))
	}
	return append(b, bytes.Repeat([]byte{MarkerNull}, n)...)
}

// nestedAMF3Objects is an object whose traits have s sealed names, whose
// first member is an object of the same traits, and so on depth times.
func nestedAMF3Objects(depth, s int) []byte {
	b := []byte{marker3Object}
	b = append(b, u29(uint32(s)<<4|0x03)...) // inline object and traits
	b = append(b, 0x01)                      // no class name
	b = append(b, bytes.Repeat([]byte{0x01}, s)...)
	for range depth {
		b = append(b, marker3Object, 0x01) // traits 0
	}
	return b
}

// nestedAMF3 is depth AMF3 containers of the given marker nested in each
// other, each counting n elements, followed by the nulls of n elements: a
// dictionary's entries take two values each.
func nestedAMF3(marker byte, depth, n int) []byte {
	nulls := n
	if marker == marker3Dictionary {
		nulls = 2 * n
	}
	var b []byte
	for range depth {
		b = append(b, marker)
		b = append(b, u29(uint32(n)<<1|1)...)
		switch marker {
		case marker3Array:
			b = append(b, 0x01) // no associative part
		case marker3Dictionary, marker3VectorObject:
			b = append(b, 0x00) // weak keys, or fixed length
			if marker == marker3VectorObject {
				b = append(b, 0x01) // no element type name
			}
		}
	}
	return append(b, bytes.Repeat([]byte{marker3Null}, nulls)...)
}

func TestNestedCountsBoundAllocation(t *testing.T) {
	const depth, n = 60, 64 << 10
	avm := append([]byte{MarkerAVMPlus}, nestedAMF3(marker3Array, depth, n)...)
	for _, c := range []struct {
		name   string
		in     []byte
		decode func([]byte) ([]any, error)
	}{
		{"amf0 strict arrays", nestedAMF0(depth, n), Decode},
		{"amf3 objects of shared traits", nestedAMF3Objects(depth, n), Decode3},
		{"amf3 dense arrays", nestedAMF3(marker3Array, depth, n), Decode3},
		{"amf3 dictionaries", nestedAMF3(marker3Dictionary, depth, n/2), Decode3},
		{"amf3 object vectors", nestedAMF3(marker3VectorObject, depth, n), Decode3},
		{"amf0 holding amf3 dense arrays", avm, Decode},
	} {
		t.Run(c.name, func(t *testing.T) {
			var err error
			got := allocated(func() { _, err = c.decode(c.in) })
			if !errors.Is(err, ErrShort) {
				t.Errorf("error %v, want ErrShort", err)
			}
			if limit := uint64(allocBound * len(c.in)); got > limit {
				t.Errorf("%d input bytes allocated %d bytes, over %d", len(c.in), got, limit)
			}
		})
	}
}

// TestCountsFillingTheMessage decodes valid messages whose counts together
// come close to their length, which the claims must still allow.
func TestCountsFillingTheMessage(t *testing.T) {
	// A strict array of strict arrays of one null each.
	const n = 1000
	b := []byte{MarkerStrictArray}
	b = binary.BigEndian.AppendUint32(b, n)
	want := make([]any, n)
	for i := range want {
		b = append(b, MarkerStrictArray, 0, 0, 0, 1, MarkerNull)
		want[i] = []any{nil}
	}
	values, err := Decode(b)
	if err != nil || !reflect.DeepEqual(values, []any{want}) {
		t.Fatalf("amf0: %v %#v", err, values)
	}

	// Objects of one set of traits with s sealed names, each a member of an
	// array: the names and every object's members are claimed.
	const s, objects = 50, 40
	b = []byte{marker3Array}
	b = append(b, u29(objects<<1|1)...)
	b = append(b, 0x01)
	for i := range objects {
		b = append(b, marker3Object)
		if i == 0 {
			b = append(b, u29(s<<4|0x03)...)
			b = append(b, 0x01)
			for j := range s {
				b = append(b, 0x03, byte('A'+j)) // inline one-byte names
			}
		} else {
			b = append(b, 0x01)
		}
		b = append(b, bytes.Repeat([]byte{marker3True}, s)...)
	}
	values, err = Decode3(b)
	if err != nil || len(values) != 1 {
		t.Fatalf("amf3: %v %#v", err, values)
	}
	arr := values[0].([]any)
	if len(arr) != objects {
		t.Fatalf("amf3: %d objects", len(arr))
	}
	for _, o := range arr {
		obj := o.(Object)
		if len(obj) != s || obj[s-1].Key != string(rune('A'+s-1)) || obj[s-1].Value != true {
			t.Fatalf("amf3 object %#v", obj)
		}
	}

	// A Decoder reset for another message claims afresh.
	d := NewDecoder(nestedAMF0(1, 100))
	if _, err := d.Decode(); err != nil {
		t.Fatal(err)
	}
	d.Reset(nestedAMF0(1, 100))
	if _, err := d.Decode(); err != nil {
		t.Fatal(err)
	}
}
