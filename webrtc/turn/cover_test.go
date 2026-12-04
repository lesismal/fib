package turn

import (
	"testing"

	"github.com/lesismal/fib/webrtc/stun"
)

// TestReserveAfterAllocated refuses to reserve an allocation for a 5-tuple
// that another request allocated since its caller looked.
func TestReserveAfterAllocated(t *testing.T) {
	c := newCore(t, ServerConfig{})
	u := c.user(clientAddr, testUser, testPass)
	if r := u.do(stun.MethodAllocate, allocateReq); code(r) != 0 {
		t.Fatalf("Allocate: %d", code(r))
	}
	p := &pendingAlloc{tuple: u.tuple(), txID: stun.NewTransactionID(), now: c.now}
	if code, _, gone := c.s.reserve(p); code != stun.CodeAllocationMismatch || len(gone) != 0 {
		t.Fatalf("reserve: %d, %d gone", code, len(gone))
	}
}
