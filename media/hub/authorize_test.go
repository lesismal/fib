package hub

import (
	"errors"
	"net/netip"
	"testing"
)

// TestAuthorize: Authorize asks OnSubscribe with the path and info given,
// returns its refusal, and allows everything without a hook.
func TestAuthorize(t *testing.T) {
	if err := New(Config{}).Authorize("p", SubscribeInfo{}); err != nil {
		t.Fatalf("no hook: %v", err)
	}
	no := errors.New("no")
	var gotPath string
	var gotInfo SubscribeInfo
	h := New(Config{OnSubscribe: func(path string, info SubscribeInfo) error {
		gotPath, gotInfo = path, info
		if info.Query != "token=ok" {
			return no
		}
		return nil
	}})
	info := SubscribeInfo{Protocol: "hls", Remote: netip.MustParseAddrPort("127.0.0.1:9"), Query: "token=ok"}
	if err := h.Authorize("live/s", info); err != nil {
		t.Fatal(err)
	}
	if gotPath != "live/s" || gotInfo != info {
		t.Fatalf("asked %q %+v", gotPath, gotInfo)
	}
	if err := h.Authorize("live/s", SubscribeInfo{Protocol: "hls"}); err != no {
		t.Fatalf("%v, want the hook's refusal", err)
	}
	// Authorize subscribes nothing.
	if _, ok := h.Stream("live/s"); ok {
		t.Fatal("Authorize made a stream")
	}
}
