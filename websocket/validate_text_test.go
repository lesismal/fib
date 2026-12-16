//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package websocket

import "testing"

// A configured ValidateText is called once per complete text message with
// the whole payload, and its answer decides: a payload utf8.Valid would
// reject is accepted when it says so.
func TestParserValidateText(t *testing.T) {
	var got [][]byte
	parser := NewParser(1 << 20)
	settings := &connSettings{validateText: func(payload []byte) bool {
		got = append(got, append([]byte(nil), payload...))
		return len(payload) == 2
	}}
	for _, frame := range [][]byte{
		clientFrame(Text, true, []byte{0xff, 0xfe}),
		clientFrame(Text, true, []byte{0xff, 0xfe, 0xfd}),
	} {
		_, complete, err := parser.feedOneBorrowedSettings(frame, settings)
		if len(got[len(got)-1]) == 2 {
			if err != nil || !complete {
				t.Fatalf("complete=%v err=%v, want a complete message", complete, err)
			}
		} else if err == nil {
			t.Fatalf("err = nil for %d bytes, want ErrInvalidPayload", len(got[len(got)-1]))
		}
	}
	if len(got) != 2 || len(got[0]) != 2 || len(got[1]) != 3 {
		t.Fatalf("validator got %q, want the two messages whole", got)
	}
	// Fragmented text is validated as one message, not per frame.
	got = nil
	parser = NewParser(1 << 20)
	settings = &connSettings{validateText: func(payload []byte) bool {
		got = append(got, append([]byte(nil), payload...))
		return true
	}}
	parser.maxMessageBytes = 1024
	for _, frame := range [][]byte{
		clientFrame(Text, false, []byte("he")),
		clientFrame(Continuation, true, []byte("llo")),
	} {
		_, _, err := parser.feedOneBorrowedSettings(frame, settings)
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(got) != 1 || string(got[0]) != "hello" {
		t.Fatalf("validator got %q, want one call with the reassembled message", got)
	}
}

// WriteMessage and Close send through the connection's configured validator:
// a validator that accepts an invalid UTF-8 payload lets the frame out, one
// that refuses it returns ErrInvalidPayload without sending, and a connection
// with none keeps utf8.Valid.
func TestWriteMessageValidateText(t *testing.T) {
	accept := &Connection{conn: &fakeTransport{}, settings: &connSettings{validateText: func([]byte) bool { return true }}}
	if err := accept.WriteMessage(Text, []byte{0xff}); err != nil {
		t.Fatalf("WriteMessage with an accepting validator: %v", err)
	}
	if n := len(accept.conn.(*fakeTransport).frames); n != 1 {
		t.Fatalf("sent %d frames, want 1", n)
	}
	refuse := &Connection{conn: &fakeTransport{}, settings: &connSettings{validateText: func([]byte) bool { return false }}}
	if err := refuse.WriteMessage(Text, []byte("ok")); err != ErrInvalidPayload {
		t.Fatalf("WriteMessage with a refusing validator = %v, want ErrInvalidPayload", err)
	}
	if n := len(refuse.conn.(*fakeTransport).frames); n != 0 {
		t.Fatalf("sent %d frames after a refusal, want 0", n)
	}
	def := &Connection{conn: &fakeTransport{}}
	if err := def.WriteMessage(Text, []byte{0xff}); err != ErrInvalidPayload {
		t.Fatalf("WriteMessage with no validator = %v, want ErrInvalidPayload", err)
	}
}

// A ServerHandler carries the Config's validator to the connections of every
// subprotocol, and a dialer carries DialerConfig's.
func TestValidateTextConfigPlumbing(t *testing.T) {
	validate := func([]byte) bool { return true }
	sh := NewHandlerWithConfig(Config{ValidateText: validate, Subprotocols: []string{"a", "b"}}, HandlerFuncs{})
	if len(sh.settings) != 3 {
		t.Fatalf("settings = %d, want 3", len(sh.settings))
	}
	for i, s := range sh.settings {
		if s.validateText == nil || !s.validateText([]byte{0xff}) {
			t.Errorf("settings[%d] does not carry the Config's validator", i)
		}
	}
	if sh.config.ValidateText == nil {
		t.Error("ServerHandler config lost ValidateText")
	}
	d := NewDialer(nil, DialerConfig{ValidateText: validate, Subprotocols: []string{"a"}})
	if len(d.settings) != 2 {
		t.Fatalf("dialer settings = %d, want 2", len(d.settings))
	}
	for i, s := range d.settings {
		if s.validateText == nil || !s.validateText([]byte{0xff}) {
			t.Errorf("dialer settings[%d] does not carry the DialerConfig's validator", i)
		}
	}
}
