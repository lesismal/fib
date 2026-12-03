//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package core

import (
	"bytes"
	"testing"
	"unsafe"

	"github.com/lesismal/fib/bufferpool"
)

// fill is n bytes counting up from seed, so that a test can tell one queued
// item's bytes from another's.
func fill(n int, seed byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = seed + byte(i)
	}
	return b
}

// roundItem is a pooled item in a round's buffer holding data, from offset on
// still to be sent, as queueLocked leaves one.
func roundItem(c *Connection, data []byte, offset int) sendItem {
	return sendItem{data: append(c.engine.acquireSendBuffer(), data...), offset: offset, pooled: true}
}

// releaseQueue gives back what the queue still holds. Callers hold c.mu.
func releaseQueue(c *Connection) {
	for i := c.sendHead; i < len(c.sends); i++ {
		c.releaseItemLocked(&c.sends[i])
	}
	c.sends, c.sendHead = nil, 0
}

// The head of a parts send with its other part queued behind it takes a
// buffer its own size when it cannot merge into the trailing item: nothing
// can merge into it once that part is behind it. A head with nothing behind
// it, and one that fits the trailing round's buffer, are queued as any send.
func TestPartsHeadTakesABufferItsSize(t *testing.T) {
	c := newOfflineConnection(newOfflineServer(t))
	c.mu.Lock()
	defer c.mu.Unlock()
	defer releaseQueue(c)
	round := cap(c.engine.acquireSendBuffer())
	head, body := fill(20, 1), fill(5000, 2)

	// Into an empty queue: the head gets a buffer of its size, the body is
	// queued as given.
	c.queueSharedPartsLocked(head, body)
	if len(c.sends) != 2 {
		t.Fatalf("queued %d items, want 2", len(c.sends))
	}
	if h := c.sends[0]; !h.pooled || !bytes.Equal(h.data, head) || cap(h.data) != bufferpool.Align(len(head)) {
		t.Fatalf("head item pooled=%v len=%d cap=%d, want its own size %d", h.pooled, len(h.data), cap(h.data), bufferpool.Align(len(head)))
	}
	if b := c.sends[1]; b.pooled || unsafe.SliceData(b.data) != unsafe.SliceData(body) {
		t.Fatal("the shared body was not queued as the caller gave it")
	}

	// Behind the shared body, a head with nothing after it may still take a
	// later send's bytes, so it gets a round's buffer.
	c.queueSharedPartsLocked(head, nil)
	if tail := c.sends[len(c.sends)-1]; !tail.pooled || cap(tail.data) != round {
		t.Fatalf("a lone head's buffer cap = %d, want a round's %d", cap(tail.data), round)
	}

	// With room in that buffer, the next head merges into it.
	c.queueSharedPartsLocked(head, body)
	if len(c.sends) != 4 || !bytes.Equal(c.sends[2].data, append(append([]byte(nil), head...), head...)) {
		t.Fatalf("queued %d items, want the head merged into the trailing round", len(c.sends))
	}

	// A handed-over body is the same: its head gets a buffer of its size.
	releaseQueue(c)
	owned := append(bufferpool.Get(len(body))[:0], body...)
	c.queueOwnedPartsLocked(head, owned, 100)
	if len(c.sends) != 2 || cap(c.sends[0].data) != bufferpool.Align(len(head)) {
		t.Fatalf("an owned send's head was queued in a buffer of cap %d", cap(c.sends[0].data))
	}
	if b := c.sends[1]; !b.owned || b.offset != 100 {
		t.Fatalf("the owned body was queued owned=%v offset=%d", b.owned, b.offset)
	}
	// One whose body has all gone keeps the head mergeable.
	c.queueOwnedPartsLocked(head, append(bufferpool.Get(8)[:0], fill(8, 3)...), 8)
	if tail := c.sends[len(c.sends)-1]; cap(tail.data) != round {
		t.Fatalf("a head whose body had gone got a buffer of cap %d, want a round's %d", cap(tail.data), round)
	}
}

// When the socket stops taking the queue, each pooled item nothing can merge
// into any more moves what it still has to send into a buffer its own size,
// if that saves at least half of its buffer. The trailing item, which a later
// round may merge into, a shared item, and an item that fills its buffer
// stay as they are, and nothing moves twice.
func TestCompactSendsMovesSealedItems(t *testing.T) {
	c := newOfflineConnection(newOfflineServer(t))
	c.mu.Lock()
	defer c.mu.Unlock()
	defer releaseQueue(c)
	round := cap(c.engine.acquireSendBuffer())

	partly := fill(3000, 1)    // the socket has taken its first 1000 bytes
	small := fill(100, 2)      // a round's few replies
	full := fill(round*3/4, 3) // a round that filled most of its buffer
	shared := fill(5000, 4)    // a body the caller shares
	tail := fill(100, 5)       // the trailing round, still open to merges
	c.sends = []sendItem{
		roundItem(c, partly, 1000),
		roundItem(c, small, 0),
		roundItem(c, full, 0),
		{data: shared},
		roundItem(c, tail, 0),
	}
	fullData := unsafe.SliceData(c.sends[2].data)
	tailData := unsafe.SliceData(c.sends[4].data)

	c.compactSendsLocked()

	if h := c.sends[0]; h.offset != 0 || !bytes.Equal(h.data, partly[1000:]) || cap(h.data) != bufferpool.Align(2000) {
		t.Fatalf("partly sent item: offset=%d len=%d cap=%d, want its 2000 bytes left in a buffer of %d",
			h.offset, len(h.data), cap(h.data), bufferpool.Align(2000))
	}
	if s := c.sends[1]; !bytes.Equal(s.data, small) || cap(s.data) != bufferpool.Align(len(small)) {
		t.Fatalf("small item: len=%d cap=%d, want a buffer of %d", len(s.data), cap(s.data), bufferpool.Align(len(small)))
	}
	if f := c.sends[2]; unsafe.SliceData(f.data) != fullData || !bytes.Equal(f.data, full) {
		t.Fatal("an item filling most of its buffer was moved")
	}
	if s := c.sends[3]; unsafe.SliceData(s.data) != unsafe.SliceData(shared) {
		t.Fatal("a shared item was moved")
	}
	if tl := c.sends[4]; unsafe.SliceData(tl.data) != tailData || cap(tl.data) != round {
		t.Fatal("the trailing item, still open to merges, was moved")
	}

	// A second stall moves nothing that has moved already.
	moved := unsafe.SliceData(c.sends[1].data)
	c.compactSendsLocked()
	if unsafe.SliceData(c.sends[1].data) != moved {
		t.Fatal("an item moved a second time")
	}

	// A trailing item the socket has taken part of takes no more merges, so
	// it moves too.
	c.sends[4].offset = 40
	c.compactSendsLocked()
	if tl := c.sends[4]; tl.offset != 0 || !bytes.Equal(tl.data, tail[40:]) || cap(tl.data) != bufferpool.Align(60) {
		t.Fatalf("partly sent trailing item: offset=%d len=%d cap=%d", tl.offset, len(tl.data), cap(tl.data))
	}
}
