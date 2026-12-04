package h264

import (
	"testing"

	"github.com/lesismal/fib/media/internal/bitio"
)

// TestSkipScalingListShort stops reading a scaling list at the end of its
// bits.
func TestSkipScalingListShort(t *testing.T) {
	r := bitio.NewReader(nil)
	skipScalingList(&r, 16)
	if r.Err() == nil {
		t.Fatal("no error")
	}
}
