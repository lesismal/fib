//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package core

import "math"

// startSplice moves each direction with SpliceTo where both sides are
// connections that allow it, now that both are attached. A direction that
// cannot be spliced goes on through Forward.
func (r *Relay) startSplice() {
	a, _ := r.a.(*Connection)
	b := r.dirs[RelayA].to.Load().conn
	if a == nil || b == nil || !a.Spliceable() || !b.Spliceable() {
		return
	}
	r.spliceDir(RelayA, a, b)
	r.spliceDir(RelayB, b, a)
}

// spliceDir splices what src reads to dst until src's peer ends its side.
// Its bytes are counted once the splice ends; a splice that fails has
// closed dst, whose close ends src through Closed.
func (r *Relay) spliceDir(from RelayEnd, src, dst *Connection) {
	d := &r.dirs[from]
	_ = src.SpliceTo(dst, Splice{
		UntilEOF: true,
		Begin:    func() int64 { return math.MaxInt64 },
		Read:     func(n int64, _ error) { d.bytes.Add(n) },
	})
}
