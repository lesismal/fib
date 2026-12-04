package hls

import (
	"crypto/aes"
	"crypto/cipher"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lesismal/fib/media/av"
)

// setCipher makes the Muxers of a test use fn for their ciphers.
func setCipher(t *testing.T, fn func(key []byte) (cipher.Block, error)) {
	newCipher = fn
	t.Cleanup(func() { newCipher = aes.NewCipher })
}

// plainBlock is an AES block whose CBC encrypters cannot have their IV set
// again: the Muxer makes a new one for every segment and part.
type plainBlock struct{ cipher.Block }

// plainMode hides every method of a BlockMode but its own.
type plainMode struct{ cipher.BlockMode }

func (b plainBlock) NewCBCEncrypter(iv []byte) cipher.BlockMode {
	return plainMode{cipher.NewCBCEncrypter(b.Block, iv)}
}

func TestMuxerEncryptionNewEncrypters(t *testing.T) {
	setCipher(t, func(key []byte) (cipher.Block, error) {
		b, err := aes.NewCipher(key)
		return plainBlock{b}, err
	})
	tw := newTwin(Config{PlaylistSize: 4, PartDuration: 500 * time.Millisecond}, 1)
	tw.tracks([]*av.Track{h264Track(t), aacTrack(t)})
	tw.feed((&source{video: true, audio: 1, gop: 50}).until(9 * time.Second))
	if keys := tw.check(t); len(keys) < 2 {
		t.Fatal(keys)
	}
}

func TestMuxerEncryptionCipherError(t *testing.T) {
	errCipher := errors.New("no cipher")
	setCipher(t, func([]byte) (cipher.Block, error) { return nil, errCipher })
	m := NewMuxer(Config{Encryption: (&testKeys{}).encryption(0)})
	m.OnTracks([]*av.Track{h264Track(t)})
	feed(m, (&source{video: true, audio: -1, gop: 50}).until(5*time.Second))
	m.mu.Lock()
	err := m.encErr
	m.mu.Unlock()
	if _, ok := m.MediaPlaylist(nil); ok || !m.Ended() || err != errCipher {
		t.Fatal("played without a cipher:", err)
	}
}

// enteredBlock is a gateBlock that says when the first block waits.
type enteredBlock struct {
	gateBlock
	entered chan struct{}
	once    *sync.Once
}

func (b enteredBlock) Encrypt(dst, src []byte) {
	b.once.Do(func() { close(b.entered) })
	b.gateBlock.Encrypt(dst, src)
}

// TestMuxerEncryptionEndsWhileSealing ends the stream, its encryption
// falling behind, while a segment is being encrypted: the encryption stops
// once it has, publishing nothing.
func TestMuxerEncryptionEndsWhileSealing(t *testing.T) {
	gate, entered := make(chan struct{}), make(chan struct{})
	var once sync.Once
	setCipher(t, func(key []byte) (cipher.Block, error) {
		b, err := aes.NewCipher(key)
		return enteredBlock{gateBlock{b, gate}, entered, &once}, err
	})
	var wg sync.WaitGroup
	enc := (&testKeys{}).async(1)
	enc.Run = func(job func()) bool {
		wg.Add(1)
		go func() {
			defer wg.Done()
			job()
		}()
		return true
	}
	m := NewMuxer(Config{Encryption: enc, MaxBytes: 32 << 10})
	m.OnTracks([]*av.Track{h264Track(t), aacTrack(t)})
	src := &source{video: true, audio: 1, gop: 50}
	// The first segment, cut at 2 s, is being encrypted when the rest come.
	feed(m, src.until(3*time.Second))
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the encryption does not start")
	}
	feed(m, src.until(30*time.Second))
	if !m.Ended() {
		t.Fatal("not ended")
	}
	close(gate)
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the encryption does not stop")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.encErr != errBacklog || len(m.segs) != 0 || m.running {
		t.Fatal(m.encErr, len(m.segs), m.running)
	}
}

// TestMuxerEncryptionBacklogAudio ends an audio-only stream, which is cut
// without waiting for a keyframe, whose encryption never runs.
func TestMuxerEncryptionBacklogAudio(t *testing.T) {
	enc := (&testKeys{}).async(1)
	enc.Run = func(func()) bool { return true }
	m := NewMuxer(Config{Encryption: enc, MaxBytes: 32 << 10})
	m.OnTracks([]*av.Track{aacTrack(t)})
	feed(m, (&source{audio: 0}).until(120*time.Second))
	if !m.Ended() || m.Bytes() > 32<<10 {
		t.Fatal(m.Ended(), m.Bytes())
	}
}

// pktAt returns a packet of track at ms milliseconds.
func pktAt(track, ms int, key bool) *av.Packet {
	d := time.Duration(ms) * time.Millisecond
	return &av.Packet{Track: track, DTS: d, PTS: d, Keyframe: key, Data: []byte{byte(track), byte(ms)}}
}

// TestMuxerHoldAgain releases a cut whose held packets bring the next cut,
// which holds the rest; new tracks then end the segment with what is held.
func TestMuxerHoldAgain(t *testing.T) {
	m := NewMuxer(Config{TargetDuration: 100 * time.Millisecond})
	m.OnTracks([]*av.Track{h264Track(t), aacTrack(t)})
	for _, p := range []*av.Packet{
		pktAt(0, 0, true), pktAt(1, 0, true), pktAt(0, 40, false), pktAt(1, 50, true),
		pktAt(0, 200, true), // the cut, waiting for the audio
		pktAt(0, 320, true), // held: the next cut
		pktAt(0, 330, false),
	} {
		m.OnPacket(p)
	}
	m.mu.Lock()
	if m.cutKey == nil || m.cutKey.DTS != 200*time.Millisecond || len(m.held) != 2 {
		t.Fatal(m.cutKey, len(m.held))
	}
	m.mu.Unlock()
	m.OnPacket(pktAt(1, 210, true))
	m.mu.Lock()
	if m.cutKey == nil || m.cutKey.DTS != 320*time.Millisecond || len(m.held) != 1 {
		t.Fatal(m.cutKey, len(m.held))
	}
	m.mu.Unlock()
	m.OnTracks([]*av.Track{h264Track(t), aacTrack(t)})
	m.mu.Lock()
	cut := m.cutKey
	m.mu.Unlock()
	if p := media(t, m); cut != nil || len(p.segs) != 2 {
		t.Fatalf("%v %+v", cut, p)
	}
}

// failingFormat is fMP4 whose New fails after its first call.
func failingFormat() Format {
	f := FMP4
	calls := 0
	f.New = func(tracks []*av.Track) (SegmentWriter, error) {
		if calls++; calls > 1 {
			return nil, errors.New("no writer")
		}
		return FMP4.New(tracks)
	}
	return f
}

// TestMuxerJumpWithoutWriter holds packets at a cut, one of them of a track
// whose clock jumped: the new timeline it starts has no writer, and the
// packets held after it go.
func TestMuxerJumpWithoutWriter(t *testing.T) {
	m := NewMuxer(Config{Format: failingFormat(), TargetDuration: 100 * time.Millisecond})
	m.OnTracks([]*av.Track{h264Track(t), aacTrack(t), aacTrack(t)})
	m.OnPacket(pktAt(0, 0, true))
	m.OnPacket(pktAt(1, 0, true))
	m.OnPacket(pktAt(2, 0, true))
	for ms := 40; ms < 11000; ms += 40 {
		m.OnPacket(pktAt(0, ms, false))
		m.OnPacket(pktAt(1, ms, true))
	}
	for _, p := range []*av.Packet{
		pktAt(0, 11000, true),  // the cut, waiting for track 1
		pktAt(2, 11010, true),  // held: 11 s after its last
		pktAt(0, 11020, false), // held
		pktAt(1, 11000, true),  // releases the cut
	} {
		m.OnPacket(p)
	}
	m.mu.Lock()
	w, held := m.writer, len(m.held)
	m.mu.Unlock()
	if w != nil || held != 0 {
		t.Fatal(w, held)
	}
	m.OnPacket(pktAt(0, 11040, false))
	m.Close()
	if !m.Ended() {
		t.Fatal("not ended")
	}
}

// nullWriter carries tracks that are not the stream's, and writes nothing.
type nullWriter struct{}

func (nullWriter) Tracks() []int                                 { return []int{-1, 0, 99} }
func (nullWriter) Init() []byte                                  { return nil }
func (nullWriter) BeginSegment()                                 {}
func (nullWriter) WritePacket(*av.Packet)                        {}
func (nullWriter) Flush(dst []byte, _ *av.Packet) ([]byte, bool) { return dst, true }
func (nullWriter) Buffered() int                                 { return 0 }

// TestMuxerNullWriter writes through a format that names tracks the stream
// does not have and writes no bytes: its segments are dropped, empty.
func TestMuxerNullWriter(t *testing.T) {
	f := FMP4
	f.New = func([]*av.Track) (SegmentWriter, error) { return nullWriter{}, nil }
	m := NewMuxer(Config{Format: f})
	m.OnTracks([]*av.Track{h264Track(t)})
	m.OnTracks([]*av.Track{h264Track(t)})
	feed(m, (&source{video: true, audio: -1, gop: 25}).until(5*time.Second))
	m.Close()
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.segs) != 0 || m.next != 0 || m.codecs == "" {
		t.Fatal(len(m.segs), m.next, m.codecs)
	}
}

// TestMuxerOnePacket ends a stream of one packet: its segment lasts a
// millisecond, there being no step to tell more.
func TestMuxerOnePacket(t *testing.T) {
	m := NewMuxer(Config{})
	m.OnTracks([]*av.Track{h264Track(t)})
	m.OnPacket(pktAt(0, 0, true))
	m.Close()
	if p := media(t, m); len(p.durs) != 1 || p.durs[0] != 0.001 {
		t.Fatalf("%+v", p)
	}
}

// TestMuxerInitsBeforeSegments changes tracks before any segment is
// listed: the initialization sections no segment can need go, the others
// stay.
func TestMuxerInitsBeforeSegments(t *testing.T) {
	m := NewMuxer(Config{})
	m.OnTracks([]*av.Track{h264Track(t)})
	m.OnTracks([]*av.Track{h264Track(t), aacTrack(t)})
	m.OnPacket(pktAt(0, 0, true))
	m.mu.Lock()
	if _, ok := m.inits[1]; ok || len(m.inits) != 1 {
		t.Fatal(len(m.inits))
	}
	m.mu.Unlock()

	// Cut segments waiting for their encryption keep theirs.
	enc := (&testKeys{}).async(0)
	enc.Run = func(func()) bool { return true }
	m = NewMuxer(Config{Encryption: enc})
	m.OnTracks([]*av.Track{h264Track(t)})
	feed(m, (&source{video: true, audio: -1, gop: 25}).until(3*time.Second))
	m.OnTracks([]*av.Track{h264Track(t), aacTrack(t)})
	m.OnPacket(pktAt(0, 3000, true))
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.cut) == 0 || len(m.segs) != 0 || len(m.inits) != 2 {
		t.Fatal(len(m.cut), len(m.segs), len(m.inits))
	}
}

// TestMuxerEncryptionNewInit changes tracks in an encrypted stream: the
// new initialization section is named in the clear, and the key again
// after it.
func TestMuxerEncryptionNewInit(t *testing.T) {
	m := NewMuxer(Config{Encryption: (&testKeys{}).encryption(0)})
	m.OnTracks([]*av.Track{h264Track(t)})
	feed(m, (&source{video: true, audio: -1, gop: 25}).until(5*time.Second))
	m.OnTracks([]*av.Track{h264Track(t), aacTrack(t)})
	feed(m, (&source{video: true, audio: 1, gop: 25, base: 5 * time.Second}).until(10*time.Second))
	b, ok := m.MediaPlaylist(nil)
	if !ok || !strings.Contains(string(b), "#EXT-X-KEY:METHOD=NONE\n#EXT-X-MAP:") ||
		strings.Count(string(b), "#EXT-X-KEY:METHOD=AES-128") != 2 {
		t.Fatalf("%s", b)
	}
}

func TestMultivariantPlaylistEmpty(t *testing.T) {
	if b, ok := NewMuxer(Config{}).MultivariantPlaylist([]byte("x"), "media.m3u8"); ok || string(b) != "x" {
		t.Fatal(string(b), ok)
	}
}

// TestMuxerFrontier checks the hint and segment lookups around segments
// cut and being encrypted.
func TestMuxerFrontier(t *testing.T) {
	m := NewMuxer(Config{})
	m.mu.Lock()
	defer m.mu.Unlock()
	// A segment whose parts are listed, the segment itself being
	// encrypted: the hint is the next segment's first part.
	m.cut = []*segment{{msn: 3, complete: true, parts: make([]part, 2), pubParts: 2}}
	if msn, part := m.hinted(); msn != 4 || part != 0 {
		t.Fatal(msn, part)
	}
	if m.segment(3) != m.cut[0] || m.segment(4) != nil || m.segment(2) != nil {
		t.Fatal("segment lookup")
	}
}

// TestHandlerIdleReset checks that an entry is kept while requests come or
// wait on it.
func TestHandlerIdleReset(t *testing.T) {
	h := &Handler{config: HandlerConfig{IdleTimeout: time.Hour}}
	e := &entry{m: NewMuxer(Config{})}
	e.timer = time.AfterFunc(time.Hour, func() {})
	defer e.timer.Stop()
	// A request just now.
	e.last.Store(time.Now().UnixNano())
	h.idle(e)
	// None for long, but one waiting.
	e.last.Store(0)
	w, err := e.m.wait(-1, -1, func() {})
	if w == nil || err != nil {
		t.Fatal(w, err)
	}
	h.idle(e)
	if !e.m.cancel(w) {
		t.Fatal("waiter gone")
	}
}
