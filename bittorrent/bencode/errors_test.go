package bencode

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
)

func TestErrorStrings(t *testing.T) {
	te := &UnmarshalTypeError{Value: "string", Type: reflect.TypeFor[int](), Offset: 7}
	if got := te.Error(); !strings.Contains(got, "string") || !strings.Contains(got, "int") || !strings.Contains(got, "7") {
		t.Fatal(got)
	}
	for _, c := range []struct {
		typ  reflect.Type
		want string
	}{
		{nil, "Unmarshal(nil)"},
		{reflect.TypeFor[int](), "non-pointer int"},
		{reflect.TypeFor[*int](), "nil *int"},
	} {
		if got := (&InvalidUnmarshalError{Type: c.typ}).Error(); !strings.Contains(got, c.want) {
			t.Fatalf("%v: %q", c.typ, got)
		}
	}
	if got := (&UnsupportedTypeError{Type: reflect.TypeFor[float64]()}).Error(); !strings.Contains(got, "float64") {
		t.Fatal(got)
	}
	inner := errors.New("boom")
	me := &MarshalerError{Type: reflect.TypeFor[int](), Err: inner}
	if !strings.Contains(me.Error(), "boom") || !errors.Is(me, inner) {
		t.Fatal(me)
	}
}

func TestRawMessageMethods(t *testing.T) {
	if _, err := (RawMessage{}).MarshalBencode(); err == nil {
		t.Fatal("empty RawMessage marshaled")
	}
	if b, err := RawMessage("i1e").MarshalBencode(); err != nil || string(b) != "i1e" {
		t.Fatal(b, err)
	}
	var nilRaw *RawMessage
	if err := nilRaw.UnmarshalBencode([]byte("i1e")); err == nil {
		t.Fatal("nil *RawMessage")
	}
	var m RawMessage
	if err := m.UnmarshalBencode([]byte("i1e")); err != nil || string(m) != "i1e" {
		t.Fatal(m, err)
	}
}

type nest []nest

type nestMap map[string]nestMap

type nestStruct struct {
	S *nestStruct `bencode:"s"`
}

type Emb struct {
	A int `bencode:"a"`
}

type unexp struct {
	X int `bencode:"x"`
}

type withEmbPtr struct {
	*Emb
	B int `bencode:"b"`
}

type withUnexported struct {
	*unexp
	hidden int
	C      int `bencode:"c"`
}

type Rec struct {
	*Rec
	R int `bencode:"r"`
}

type clashL struct{ N int }
type clashR struct{ N int }

type clashes struct {
	clashL
	clashR
	Emb
	A int `bencode:"a"` // shallower than Emb.A, wins
}

type tagged struct {
	Emb
	clashL
	Z int `bencode:"N"` // tagged, shallower: wins over clashL.N
}

type tagVsUntagged struct {
	TagA
	UntagA
}

type TagA struct {
	V int `bencode:"V"`
}

type UntagA struct {
	V int
}

type ptrMarshaler struct{ s string }

func (p *ptrMarshaler) MarshalBencode() ([]byte, error) { return Marshal(p.s) }

type errMarshaler struct{}

func (errMarshaler) MarshalBencode() ([]byte, error) { return nil, errors.New("nope") }

type badWriter struct{}

func (badWriter) Write([]byte) (int, error) { return 0, errors.New("write failed") }

func TestDecodeErrorPaths(t *testing.T) {
	deep := func(open, end string, n int) []byte {
		return []byte(strings.Repeat(open, n) + strings.Repeat(end, n))
	}
	type mapBK map[[2]byte]int
	cases := []struct {
		name string
		in   []byte
		v    any
	}{
		{"list into int bad", []byte("lx"), new(int)},
		{"raw invalid", []byte("li1"), new(RawMessage)},
		{"unmarshaler cut", []byte("3:ab"), new(upper)},
		{"int below int64", []byte("i-9223372036854775809e"), new(int64)},
		{"string into []int", []byte("1:a"), new([]int)},
		{"string into error", []byte("1:a"), new(error)},
		{"list into error", []byte("le"), new(error)},
		{"nested slice too deep", deep("l", "e", 300), new(nest)},
		{"list cut", []byte("li1e"), new([]int)},
		{"array overflow bad", []byte("li1ei2x"), new([1]int)},
		{"list bad item", []byte("lxe"), new([]int)},
		{"dict bad key", []byte("d9:ae"), new(map[string]int)},
		{"struct too deep", []byte(strings.Repeat("d1:s", 300) + "le" + strings.Repeat("e", 300)), new(nestStruct)},
		{"struct skip bad", []byte("d1:zxe"), new(nestStruct)},
		{"map too deep", []byte(strings.Repeat("d1:a", 300) + "de" + strings.Repeat("e", 300)), new(nestMap)},
		{"map short key bad value", []byte("d1:axe"), new(mapBK)},
		{"map bad value", []byte("d1:axe"), new(map[string]int)},
		{"any bad int", []byte("lixe"), new(any)},
		{"any bad string", []byte("l9:ae"), new(any)},
		{"any dict too deep", []byte(strings.Repeat("d1:a", 300) + "i1e" + strings.Repeat("e", 300)), new(any)},
		{"any dict bad value", []byte("d1:axe"), new(any)},
		{"any bad byte", []byte("lxe"), new(any)},
	}
	for _, c := range cases {
		err := Unmarshal(c.in, c.v)
		if err == nil {
			t.Errorf("%s: no error", c.name)
			continue
		}
		var te *UnmarshalTypeError
		var se *SyntaxError
		if !errors.As(err, &te) && !errors.As(err, &se) {
			t.Errorf("%s: unexpected error type %T %v", c.name, err, err)
		}
	}
}

func TestDecodeOddTargets(t *testing.T) {
	// An interface holding a pointer decodes through it.
	n := 0
	var x any = &n
	if err := Unmarshal([]byte("i5e"), &x); err != nil || n != 5 {
		t.Fatal(n, err)
	}
	// A short list zeroes the rest of an array.
	arr := [3]int{7, 8, 9}
	if err := Unmarshal([]byte("li1ee"), &arr); err != nil || arr != [3]int{1, 0, 0} {
		t.Fatal(arr, err)
	}
	// A key of the wrong length for an array key is a type error; the rest
	// still decodes.
	m := map[[2]byte]int{}
	var te *UnmarshalTypeError
	if err := Unmarshal([]byte("d1:ai1e2:bbi2ee"), &m); !errors.As(err, &te) || m[[2]byte{'b', 'b'}] != 2 {
		t.Fatal(m, err)
	}
	// An integer no int64 holds is nil in an any, the rest decoded.
	var a any
	if err := Unmarshal([]byte("li99999999999999999999ei1ee"), &a); !errors.As(err, &te) ||
		!reflect.DeepEqual(a, []any{nil, int64(1)}) {
		t.Fatal(a, err)
	}
	// Nil embedded pointers are allocated.
	var w withEmbPtr
	if err := Unmarshal([]byte("d1:ai3e1:bi4ee"), &w); err != nil || w.Emb == nil || w.A != 3 || w.B != 4 {
		t.Fatal(w, err)
	}
	// An embedded pointer to an unexported struct and unexported fields are
	// skipped.
	var u withUnexported
	if err := Unmarshal([]byte("d1:ci1e1:xi2ee"), &u); err != nil || u.C != 1 || u.unexp != nil || u.hidden != 0 {
		t.Fatal(u, err)
	}
	// A self-embedding struct does not loop.
	var r Rec
	if err := Unmarshal([]byte("d1:ri1ee"), &r); err != nil || r.R != 1 {
		t.Fatal(r, err)
	}
}

func TestFieldClashes(t *testing.T) {
	var c clashes
	// N is ambiguous (two embedded at the same depth) and dropped; A is the
	// outer field's.
	if err := Unmarshal([]byte("d1:Ni9e1:ai1ee"), &c); err != nil || c.A != 1 || c.Emb.A != 0 || c.clashL.N != 0 || c.clashR.N != 0 {
		t.Fatalf("%+v %v", c, err)
	}
	b, err := Marshal(&c)
	if err != nil || string(b) != "d1:ai1ee" {
		t.Fatalf("%q %v", b, err)
	}
	var tg tagged
	if err := Unmarshal([]byte("d1:Ni2ee"), &tg); err != nil || tg.Z != 2 || tg.clashL.N != 0 {
		t.Fatalf("%+v %v", tg, err)
	}
	// Of two at the same depth, the tagged one wins.
	var tu tagVsUntagged
	if err := Unmarshal([]byte("d1:Vi3ee"), &tu); err != nil || tu.TagA.V != 3 || tu.UntagA.V != 0 {
		t.Fatalf("%+v %v", tu, err)
	}
}

func TestEncodePaths(t *testing.T) {
	ok := []struct {
		v    any
		want string
	}{
		{false, "i0e"},
		{[2]int{1, 2}, "li1ei2ee"},
		{&struct {
			H [2]byte `bencode:"h"`
		}{[2]byte{'a', 'b'}}, "d1:h2:abe"},
		{map[string]*int{"a": nil}, "de"},
		{&struct {
			P ptrMarshaler `bencode:"p"`
		}{ptrMarshaler{"x"}}, "d1:p1:xe"},
		{withEmbPtr{B: 1}, "d1:bi1ee"},
		{withEmbPtr{Emb: &Emb{A: 2}, B: 1}, "d1:ai2e1:bi1ee"},
	}
	for _, c := range ok {
		b, err := Marshal(c.v)
		if err != nil || string(b) != c.want {
			t.Errorf("%#v: %q %v", c.v, b, err)
		}
	}
	bad := []any{
		nil,
		RawMessage{},
		(*upper)(nil),
		errMarshaler{},
		map[string]any{"a": 1.5},
	}
	for _, v := range bad {
		if _, err := Marshal(v); err == nil {
			t.Errorf("%#v: no error", v)
		}
	}
	var me *MarshalerError
	if _, err := Marshal(errMarshaler{}); !errors.As(err, &me) {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	enc := NewEncoder(&buf)
	if err := enc.Encode("ab"); err != nil {
		t.Fatal(err)
	}
	if err := enc.Encode(1.5); err == nil {
		t.Fatal("float encoded")
	}
	if err := enc.Encode(int64(3)); err != nil || buf.String() != "2:abi3e" {
		t.Fatal(buf.String(), err)
	}
	if err := NewEncoder(badWriter{}).Encode(1); err == nil {
		t.Fatal("write error lost")
	}
}

func TestDecoderReaderErrors(t *testing.T) {
	readErr := errors.New("read failed")
	cases := []struct {
		name   string
		r      io.Reader
		limits Limits
		want   error // nil: any error
	}{
		{"read error mid-value", io.MultiReader(strings.NewReader("l"), errReader{readErr}), Limits{}, readErr},
		{"cut between values", strings.NewReader("l"), Limits{}, io.ErrUnexpectedEOF},
		{"too large", strings.NewReader("llleee"), Limits{MaxSize: 3}, errTooLarge},
		{"integer cut", strings.NewReader("i1"), Limits{}, io.ErrUnexpectedEOF},
		{"integer too large", strings.NewReader("i12345e"), Limits{MaxSize: 3}, errTooLarge},
		{"integer bad byte", strings.NewReader("i1xe"), Limits{}, nil},
		{"length cut", strings.NewReader("12"), Limits{}, io.ErrUnexpectedEOF},
		{"length bad byte", strings.NewReader("1x:"), Limits{}, nil},
		{"length too large", strings.NewReader("99999:"), Limits{MaxSize: 10}, errTooLarge},
		{"string too large", strings.NewReader("9:abcdefghi"), Limits{MaxSize: 10}, errTooLarge},
		{"stray e", strings.NewReader("e"), Limits{}, nil},
		{"bad byte", strings.NewReader("x"), Limits{}, nil},
	}
	for _, c := range cases {
		d := NewDecoder(c.r)
		d.SetLimits(c.limits)
		var v any
		err := d.Decode(&v)
		if err == nil {
			t.Errorf("%s: no error", c.name)
			continue
		}
		if c.want != nil && !errors.Is(err, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, err, c.want)
		}
		if c.want == nil {
			var se *SyntaxError
			if !errors.As(err, &se) {
				t.Errorf("%s: got %T %v, want a SyntaxError", c.name, err, err)
			}
		}
	}

	d := NewDecoder(strings.NewReader("i1e"))
	if !d.More() {
		t.Fatal("More before decoding")
	}
	var n int
	if err := d.Decode(&n); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if d.More() {
		t.Fatal("More at the end")
	}

	bd := NewBytesDecoder([]byte("i1etail"))
	if err := bd.Decode(&n); err != nil {
		t.Fatal(err)
	}
	rest, _ := io.ReadAll(bd.Buffered())
	if string(rest) != "tail" {
		t.Fatalf("Buffered %q", rest)
	}

	if _, _, err := Split([]byte("x")); err == nil {
		t.Fatal("Split of invalid input")
	}
	var se *SyntaxError
	if _, err := Lookup([]byte("d1:a"), "a"); !errors.As(err, &se) || !strings.Contains(se.Error(), "offset") {
		t.Fatal("Lookup of invalid input", err)
	}
}

type errReader struct{ err error }

func (r errReader) Read([]byte) (int, error) { return 0, r.err }
