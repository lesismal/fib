package ice

import (
	"errors"
	"net/netip"
	"testing"
	"time"

	"github.com/lesismal/fib/webrtc/stun"
)

// controllingCheck builds a check from a controlling peer, as an SFU's
// client sends to a lite agent, nominating with USE-CANDIDATE if nominate.
func controllingCheck(a *Agent, nominate bool) []byte {
	return controllingCheckPrio(a, Priority(PeerReflexive, 65535, 1), nominate)
}

func controllingCheckPrio(a *Agent, prio uint32, nominate bool) []byte {
	ufrag, pwd := a.LocalCredentials()
	var m stun.Message
	m.Build(stun.BindingRequest, stun.NewTransactionID())
	m.AddString(stun.AttrUsername, ufrag+":"+testRufrag)
	m.AddUint32(stun.AttrPriority, prio)
	m.AddUint64(stun.AttrICEControlling, 1)
	if nominate {
		m.Add(stun.AttrUseCandidate, nil)
	}
	m.AddIntegrity([]byte(pwd))
	m.AddFingerprint()
	return m.Raw
}

// TestRemoteCandidatesBounded floods a lite agent, once its pair is
// selected, with authenticated checks from ever new ports, as a peer that
// knows the password can: every check is answered, but the agent holds no
// more than MaxRemoteCandidates candidates and MaxPairs pairs, and the
// selected pair keeps working.
func TestRemoteCandidatesBounded(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	var answered, sent int
	a, err := NewAgent(Config{
		Lite: true,
		Send: func(_ LocalID, _ netip.AddrPort, b []byte) {
			sent++
			var m stun.Message
			if m.Decode(b) == nil && m.Type == stun.BindingSuccess {
				answered++
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if a.cfg.MaxRemoteCandidates != 2*a.cfg.MaxPairs {
		t.Fatalf("default MaxRemoteCandidates %d", a.cfg.MaxRemoteCandidates)
	}
	_ = a.Gather([]Socket{{ID: 1, Addrs: []netip.AddrPort{addrA}}}, now)
	_ = a.SetRemoteCredentials(testRufrag, testRpwd, now)
	if err := a.HandlePacket(1, addrB, controllingCheck(a, true), now); err != nil {
		t.Fatal(err)
	}
	if p, ok := a.SelectedPair(); !ok || p.Remote.AddrPort() != addrB {
		t.Fatal("no pair selected")
	}
	const flood = 5000
	for i := range flood {
		from := netip.AddrPortFrom(netip.MustParseAddr("10.0.1.2"), uint16(10000+i))
		if err := a.HandlePacket(1, from, controllingCheck(a, false), now); err != nil {
			t.Fatal(err)
		}
	}
	if answered != flood+1 || sent != flood+1 {
		t.Fatalf("%d of %d checks answered, %d sent", answered, flood+1, sent)
	}
	if len(a.remotes) > a.cfg.MaxRemoteCandidates || len(a.remoteIndex) != len(a.remotes) || len(a.pairs) > a.cfg.MaxPairs {
		t.Fatalf("%d remotes, %d indexed, %d pairs", len(a.remotes), len(a.remoteIndex), len(a.pairs))
	}
	if p, ok := a.SelectedPair(); !ok || p.Remote.AddrPort() != addrB || a.State() != StateConnected {
		t.Fatalf("selected pair lost, state %v", a.State())
	}
	// The selected pair still takes checks, nominations among them.
	if err := a.HandlePacket(1, addrB, controllingCheck(a, true), now); err != nil {
		t.Fatal(err)
	}
	if p, ok := a.SelectedPair(); !ok || p.Remote.AddrPort() != addrB {
		t.Fatal("selected pair lost")
	}
	// A peer that moves to a new address is still heard: an unpaired
	// peer-reflexive candidate makes room for it, and its pair, of higher
	// priority than the flood's, is kept.
	moved := netip.MustParseAddrPort("10.0.0.2:3999")
	if err := a.HandlePacket(1, moved, controllingCheckPrio(a, Priority(Host, 65535, 1), true), now); err != nil {
		t.Fatal(err)
	}
	if p, ok := a.SelectedPair(); !ok || p.Remote.AddrPort() != moved {
		t.Fatal("the nomination from a new address was not taken")
	}
}

// TestMaxRemoteCandidates checks the limit on signaled candidates: past it
// one is refused, unless an unpaired peer-reflexive candidate makes room,
// and a check from a new address is answered without being learned.
func TestMaxRemoteCandidates(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	var last stun.Message
	a, err := NewAgent(Config{
		Lite:                true,
		MaxPairs:            1,
		MaxRemoteCandidates: 2,
		Send: func(_ LocalID, _ netip.AddrPort, b []byte) {
			_ = last.Decode(append([]byte(nil), b...))
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = a.Gather([]Socket{{ID: 1, Addrs: []netip.AddrPort{addrA}}}, now)
	_ = a.SetRemoteCredentials(testRufrag, testRpwd, now)
	host := func(port uint16, prio uint32) Candidate {
		return Candidate{Type: Host, Address: addrB.Addr(), Port: port, Priority: prio, Foundation: "h"}
	}
	if err := a.AddRemoteCandidate(host(2000, 100), now); err != nil {
		t.Fatal(err)
	}
	// A low-priority peer-reflexive candidate: its pair is pruned at once,
	// MaxPairs being 1, which leaves it unpaired.
	prflx := netip.MustParseAddrPort("10.0.0.2:2001")
	var lowCheck stun.Message
	lowCheck.Build(stun.BindingRequest, stun.NewTransactionID())
	ufrag, pwd := a.LocalCredentials()
	lowCheck.AddString(stun.AttrUsername, ufrag+":"+testRufrag)
	lowCheck.AddUint32(stun.AttrPriority, 1)
	lowCheck.AddUint64(stun.AttrICEControlling, 1)
	lowCheck.AddIntegrity([]byte(pwd))
	if err := a.HandlePacket(1, prflx, lowCheck.Raw, now); err != nil {
		t.Fatal(err)
	}
	if len(a.remotes) != 2 || len(a.pairs) != 1 {
		t.Fatalf("%d remotes, %d pairs", len(a.remotes), len(a.pairs))
	}
	// At the limit, the unpaired peer-reflexive candidate gives way.
	if err := a.AddRemoteCandidate(host(2002, 200), now); err != nil {
		t.Fatal(err)
	}
	if len(a.remotes) != 2 || a.remoteIndex[prflx] != nil {
		t.Fatalf("%d remotes, prflx kept", len(a.remotes))
	}
	// With every candidate signaled, the next is refused.
	if err := a.AddRemoteCandidate(host(2003, 300), now); !errors.Is(err, ErrTooManyCandidates) {
		t.Fatalf("got %v, want ErrTooManyCandidates", err)
	}
	// The same address again is no new candidate.
	if err := a.AddRemoteCandidate(host(2000, 100), now); err != nil {
		t.Fatal(err)
	}
	// A check from a new address is answered, and not learned.
	from := netip.MustParseAddrPort("10.0.0.2:2004")
	if err := a.HandlePacket(1, from, controllingCheck(a, true), now); err != nil {
		t.Fatal(err)
	}
	if last.Type != stun.BindingSuccess || len(a.remotes) != 2 || a.remoteIndex[from] != nil {
		t.Fatalf("answer %v, %d remotes", last.Type, len(a.remotes))
	}
	// A restart forgets them all.
	if err := a.Restart("", "", now); err != nil {
		t.Fatal(err)
	}
	if len(a.remotes) != 0 || len(a.remoteIndex) != 0 {
		t.Fatalf("%d remotes, %d indexed after restart", len(a.remotes), len(a.remoteIndex))
	}
}
