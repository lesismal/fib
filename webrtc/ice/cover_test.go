package ice

import (
	"net/netip"
	"testing"
	"time"
)

// TestRemoveWithTransactions withdraws a transport while it has a gathering
// request and a check in flight: the check stops, the gathering request
// goes on, and gathering done again changes nothing.
func TestRemoveWithTransactions(t *testing.T) {
	server := netip.MustParseAddrPort("192.0.2.1:3478")
	done := 0
	a, err := NewAgent(Config{
		STUNServers:     []netip.AddrPort{server},
		Send:            func(LocalID, netip.AddrPort, []byte) {},
		OnGatheringDone: func() { done++ },
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(0, 0)
	if err := a.Gather([]Socket{{ID: 1, Addrs: []netip.AddrPort{addrA}}}, now); err != nil {
		t.Fatal(err)
	}
	_ = a.SetRemoteCredentials(testRufrag, testRpwd, now)
	_ = a.AddRemoteCandidate(Candidate{Type: Host, Address: addrB.Addr(), Port: addrB.Port(), Priority: 1, Foundation: "1"}, now)
	a.HandleTimeout(now)
	checks := 0
	for _, p := range a.txs {
		if p.kind != txGather {
			checks++
		}
	}
	if len(a.txs) != 2 || checks != 1 {
		t.Fatalf("%d transactions, %d checks", len(a.txs), checks)
	}
	a.RemoveLocalCandidates(1, now)
	if len(a.txs) != 1 || len(a.locals) != 0 {
		t.Fatalf("%d transactions, %d local candidates", len(a.txs), len(a.locals))
	}
	for _, p := range a.txs {
		if p.kind != txGather {
			t.Fatal("the check of the transport withdrawn goes on")
		}
	}
	a.gatherFired, a.gathering = true, false
	a.checkGatheringDone()
	if done != 0 {
		t.Fatalf("gathering done %d times", done)
	}
}
