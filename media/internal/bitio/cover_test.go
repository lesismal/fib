package bitio

import "testing"

// TestBits64Short reads 32 bits or fewer with Bits64.
func TestBits64Short(t *testing.T) {
	r := NewReader([]byte{0xde, 0xad, 0xbe, 0xef, 0x01})
	if v := r.Bits64(8); v != 0xde {
		t.Fatalf("%#x", v)
	}
	if v := r.Bits64(32); v != 0xadbeef01 {
		t.Fatalf("%#x", v)
	}
	if r.Err() != nil {
		t.Fatal(r.Err())
	}
}
