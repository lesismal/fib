package ice

import (
	"net/netip"
	"testing"
	"time"

	"github.com/lesismal/fib/webrtc/stun"
)

// TestCheckNamingAnotherPeer checks that a check with this agent's
// password but another remote ufrag than the signaled one, such as one from
// before an ICE restart, is answered but selects nothing, even nominated to
// a lite agent; with the signaled ufrag it selects the pair.
func TestCheckNamingAnotherPeer(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	answered := 0
	a, err := NewAgent(Config{
		Lite: true,
		Send: func(_ LocalID, _ netip.AddrPort, b []byte) {
			var m stun.Message
			if m.Decode(b) == nil && m.Type == stun.BindingSuccess {
				answered++
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = a.Gather([]Socket{{ID: 1, Addrs: []netip.AddrPort{addrA}}}, now)
	_ = a.SetRemoteCredentials(testRufrag, testRpwd, now)
	check := func(rufrag string) []byte {
		ufrag, pwd := a.LocalCredentials()
		var m stun.Message
		m.Build(stun.BindingRequest, stun.NewTransactionID())
		m.AddString(stun.AttrUsername, ufrag+":"+rufrag)
		m.AddUint32(stun.AttrPriority, Priority(PeerReflexive, 65535, 1))
		m.AddUint64(stun.AttrICEControlling, 1)
		m.Add(stun.AttrUseCandidate, nil)
		m.AddIntegrity([]byte(pwd))
		m.AddFingerprint()
		return m.Raw
	}
	victim := netip.MustParseAddrPort("192.0.2.7:9")
	if err := a.HandlePacket(1, victim, check("someone-else"), now); err != nil {
		t.Fatal(err)
	}
	if _, ok := a.SelectedPair(); ok || answered != 1 || len(a.remotes) != 0 {
		t.Fatalf("selected %v, %d answered, %d remotes", ok, answered, len(a.remotes))
	}
	if err := a.HandlePacket(1, addrB, check(testRufrag), now); err != nil {
		t.Fatal(err)
	}
	if p, ok := a.SelectedPair(); !ok || p.Remote.AddrPort() != addrB {
		t.Fatal("the signaled peer's nomination selected nothing")
	}
}
