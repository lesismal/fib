// This file re-exports package core's relay: Relay and the read holds it
// keeps apart from the application's.

package fib

import "github.com/lesismal/fib/core"

// HoldReason says whose hold Connection.HoldReadsFor sets or lifts. Each
// reason is a hold of its own, and the connection reads only while none is
// set, so that one holder letting go never lifts another's hold.
type HoldReason = core.HoldReason

// HoldApp is the application's hold, the one Connection.HoldReads sets.
const HoldApp = core.HoldApp

// HoldRelay is a relay's hold, which Relay sets on the side whose peer has
// more than its watermark still to send.
const HoldRelay = core.HoldRelay

// DefaultRelayWatermark is RelayConfig.Watermark's default: how much may wait
// to go to one side of a Relay before the other side's reads are held.
const DefaultRelayWatermark = core.DefaultRelayWatermark

// Relay carries what each of two sides reads to the other, each side paced
// by the other's backlog with HoldRelay holds; see core.Relay.
type Relay = core.Relay

// RelayConfig says how a Relay paces and moves what it carries.
type RelayConfig = core.RelayConfig

// RelaySide is one side of a Relay: a *Connection, a *http.Tunnel, or
// anything else that can tell when its backlog has drained.
type RelaySide = core.RelaySide

// RelayEnd names a side of a Relay.
type RelayEnd = core.RelayEnd

// RelayA is the side a Relay was made with, which may begin before the
// other is there.
const RelayA = core.RelayA

// RelayB is the side Relay.Attach joins to it.
const RelayB = core.RelayB

// NewRelay returns a relay whose side A is a, which carries nothing until
// Relay.Attach joins side B: what a sends meanwhile is kept, up to the
// watermark, and a's reads are held past it.
func NewRelay(a RelaySide, cfg RelayConfig) *Relay { return core.NewRelay(a, cfg) }

// RelayQueue is a RelaySide whose sends queue on a connection of its own,
// as an HTTP/1.1 tunnel's do, whose backlog a Relay looks at without its
// lock.
type RelayQueue = core.RelayQueue
