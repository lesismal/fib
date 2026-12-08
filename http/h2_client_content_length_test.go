package http

import (
	"testing"

	"github.com/lesismal/fib/hpack"
)

// A response with more than one content-length is malformed unless they all
// agree (RFC 9113 section 8.1.1, RFC 9110 section 8.6), as the server takes a
// request's: the client neither picks the first of values that conflict nor
// lets an empty first value hide the others.
func TestH2ClientResponseContentLengths(t *testing.T) {
	req := mustRequest(t, "GET", "http://example.com", nil)
	response := func(lengths ...string) []hpack.HeaderField {
		fields := []hpack.HeaderField{{Name: ":status", Value: "200"}}
		for _, v := range lengths {
			fields = append(fields, hpack.HeaderField{Name: "content-length", Value: v})
		}
		return fields
	}
	for _, lengths := range [][]string{
		{"5", "6"},
		{"5", "5", "6"},
		{"", "6"},
		{"5", ""},
		{"5", "05"},
	} {
		if resp, err := h2NewResponse(response(lengths...), req); err == nil {
			t.Errorf("content-length %q: got length %d, want an error", lengths, resp.ContentLength)
		}
	}
	for _, tc := range []struct {
		lengths []string
		want    int64
	}{
		{nil, -1},
		{[]string{""}, -1},
		{[]string{"5"}, 5},
		{[]string{"5", "5"}, 5},
		{[]string{"0", "0", "0"}, 0},
	} {
		resp, err := h2NewResponse(response(tc.lengths...), req)
		if err != nil {
			t.Errorf("content-length %q: %v", tc.lengths, err)
			continue
		}
		if resp.ContentLength != tc.want {
			t.Errorf("content-length %q: length %d, want %d", tc.lengths, resp.ContentLength, tc.want)
		}
	}
}
