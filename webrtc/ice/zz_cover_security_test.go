package ice

import (
	"net/netip"
	"testing"
)

// An Agent made without NewAgent, as the package's own tests make them,
// still indexes the remote candidates it adds, so that a check from one is
// found by its address.
func TestAddRemoteIndexesWithoutNewAgent(t *testing.T) {
	a := &Agent{controlling: true}
	addr := netip.MustParseAddrPort("192.0.2.7:4000")
	r := &Candidate{Address: addr.Addr(), Port: addr.Port()}
	a.addRemote(r)
	if len(a.remotes) != 1 || a.remotes[0] != r {
		t.Fatalf("remotes %v", a.remotes)
	}
	if got := a.remoteIndex[addr]; got != r {
		t.Fatalf("index of %v: %v, want the candidate added", addr, got)
	}
}
