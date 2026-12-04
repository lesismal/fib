package amf

import (
	"errors"
	"testing"
)

func TestAMF3ShortContainers(t *testing.T) {
	for _, b := range [][]byte{
		// A dictionary that ends before its weak-keys flag.
		{marker3Dictionary, 0x01},
		// An object vector that ends inside its element type's name.
		{marker3VectorObject, 0x03, 0x00, 0x0b},
	} {
		if _, err := Decode3(b); !errors.Is(err, ErrShort) {
			t.Errorf("% x: %v", b, err)
		}
	}
}
