package http3

import (
	"testing"

	fibhttp "github.com/lesismal/fib/http"
)

func TestDefaultConfigStreamsRequestBodies(t *testing.T) {
	config := DefaultConfig()
	if !config.StreamRequestBody || config.StreamRequestBodyThreshold != fibhttp.DefaultStreamRequestBodyThreshold ||
		config.StreamRequestBodyAtHeader == nil || config.MaxStreamedBodyBytes != 0 {
		t.Fatalf("DefaultConfig streaming: %+v", config)
	}
}

func TestDefaultClientConfigStreamsResponseBodies(t *testing.T) {
	config := DefaultClientConfig()
	if !config.StreamResponseBody || config.StreamResponseBodyThreshold != fibhttp.DefaultStreamResponseBodyThreshold ||
		!config.StreamUnknownLengthAtHeader || config.MaxStreamedBodyBytes != 0 {
		t.Fatalf("DefaultClientConfig streaming: %+v", config)
	}
}
