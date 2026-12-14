package http

import (
	stdhttp "net/http"
	"testing"
)

func TestDefaultConfigStreamsRequestBodies(t *testing.T) {
	config := DefaultConfig()
	if !config.StreamRequestBody || config.StreamRequestBodyThreshold != DefaultStreamRequestBodyThreshold ||
		config.StreamRequestBodyAtHeader == nil || config.MaxStreamedBodyBytes != 0 {
		t.Fatalf("DefaultConfig streaming: %+v", config)
	}
	if DefaultStreamRequestBodyThreshold != 4<<10 {
		t.Fatalf("DefaultStreamRequestBodyThreshold = %d, want 4096", DefaultStreamRequestBodyThreshold)
	}
	if zero := (Config{}); zero.StreamRequestBody || zero.StreamRequestBodyThreshold != 0 || zero.StreamRequestBodyAtHeader != nil {
		t.Fatal("a zero Config streams")
	}
}

func TestDefaultClientConfigStreamsResponseBodies(t *testing.T) {
	config := DefaultClientConfig()
	if !config.StreamResponseBody || config.StreamResponseBodyThreshold != DefaultStreamResponseBodyThreshold ||
		!config.StreamUnknownLengthAtHeader || config.MaxStreamedBodyBytes != 0 {
		t.Fatalf("DefaultClientConfig streaming: %+v", config)
	}
	if DefaultStreamResponseBodyThreshold != 4<<10 {
		t.Fatalf("DefaultStreamResponseBodyThreshold = %d, want 4096", DefaultStreamResponseBodyThreshold)
	}
}

func TestStreamsGRPCAtHeader(t *testing.T) {
	for _, tc := range []struct {
		major  int
		method string
		ct     []string
		want   bool
	}{
		{2, "POST", []string{"application/grpc"}, true},
		{2, "POST", []string{"application/grpc+proto"}, true},
		{2, "POST", []string{"Application/GRPC;charset=utf-8"}, true},
		{3, "POST", []string{"application/grpc+json"}, true},
		{1, "POST", []string{"application/grpc"}, false},
		{2, "GET", []string{"application/grpc"}, false},
		{2, "POST", []string{"application/grpc-web"}, false},
		{2, "POST", []string{"application/grpcx"}, false},
		{2, "POST", []string{"application/json"}, false},
		{2, "POST", []string{"application/grp"}, false},
		{2, "POST", nil, false},
		{2, "POST", []string{"application/grpc", "application/grpc"}, false},
	} {
		r := &stdhttp.Request{ProtoMajor: tc.major, Method: tc.method, Header: stdhttp.Header{}}
		if tc.ct != nil {
			r.Header["Content-Type"] = tc.ct
		}
		if got := StreamsGRPCAtHeader(r); got != tc.want {
			t.Errorf("HTTP/%d %s %q: %v, want %v", tc.major, tc.method, tc.ct, got, tc.want)
		}
	}
}

// TestSetStreamRequestBodyAtHeader checks that the setter installs the hook
// and returns the config it changed, and that nil clears it.
func TestSetStreamRequestBodyAtHeader(t *testing.T) {
	config := DefaultConfig()
	picked := func(*stdhttp.Request) bool { return true }
	if got := config.SetStreamRequestBodyAtHeader(picked); got != &config {
		t.Fatal("SetStreamRequestBodyAtHeader did not return the config")
	}
	if config.StreamRequestBodyAtHeader == nil || !config.StreamRequestBodyAtHeader(nil) {
		t.Fatal("SetStreamRequestBodyAtHeader did not install the hook")
	}
	config.SetStreamRequestBodyAtHeader(nil)
	if config.StreamRequestBodyAtHeader != nil {
		t.Fatal("SetStreamRequestBodyAtHeader(nil) did not clear the hook")
	}
}

// wholeConfig is DefaultConfig with StreamRequestBody off, as DefaultConfig
// was before it streamed bodies, for the tests of bodies read whole.
func wholeConfig() Config {
	config := DefaultConfig()
	config.StreamRequestBody = false
	return config
}

// newWholeHandler is NewHandler with wholeConfig.
func newWholeHandler(handler Handler) *ServerHandler {
	return NewHandlerWithConfig(wholeConfig(), handler)
}

// serveWholeHTTP1 is serveHTTP1 with wholeConfig.
func serveWholeHTTP1(t *testing.T, handler HandlerFunc) string {
	t.Helper()
	return serve(t, newWholeHandler(handler))
}

// wholeClientConfig is DefaultClientConfig with StreamResponseBody off, for
// the tests of responses read whole.
func wholeClientConfig() ClientConfig {
	config := DefaultClientConfig()
	config.StreamResponseBody = false
	return config
}
