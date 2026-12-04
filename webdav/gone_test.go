//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"encoding/xml"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	fibhttp "github.com/lesismal/fib/http"
)

// bigPropsFile is a File with a dead property of 40 KiB, whose response
// alone fills a streamed Multi-Status past what it gathers before writing.
type bigPropsFile struct{ File }

func (bigPropsFile) DeadProps() (map[xml.Name]Property, error) {
	p := prop("urn:x", "big", strings.Repeat("x", 40<<10))
	return map[xml.Name]Property{p.XMLName: p}, nil
}

func (bigPropsFile) Patch([]Proppatch) error { return nil }

// TestClientGoneMidWrite checks a GET and a PROPFIND whose client goes
// while the Handler reads what to send next: the write that follows fails,
// and the file is closed.
func TestClientGoneMidWrite(t *testing.T) {
	for _, method := range []string{"GET", "PROPFIND"} {
		t.Run(method, func(t *testing.T) {
			reading, gate, closed := make(chan struct{}), make(chan struct{}), make(chan struct{})
			openGate := sync.OnceFunc(func() { close(gate) })
			t.Cleanup(openGate)
			// block is called once the response has begun, or is about to,
			// and waits for the client to go.
			block := sync.OnceFunc(func() {
				close(reading)
				select {
				case <-gate:
				case <-time.After(testTimeout):
				}
			})
			closer := sync.OnceValue(func() error { close(closed); return nil })
			calls := 0
			fs := &hookFS{FileSystem: NewMemFS(),
				stat: func(name string) (os.FileInfo, error) {
					switch name {
					case "/file":
						return fakeInfo{name: "file", size: 1 << 20}, nil
					case "/dir":
						return fakeInfo{name: "dir", mode: os.ModeDir | 0o755}, nil
					}
					return nil, errPass
				},
				open: func(name string, _ int) (File, error) {
					switch name {
					case "/file":
						return &hookFile{close: closer,
							seek: func(o int64, _ int) (int64, error) { return o, nil },
							read: func(p []byte) (int, error) {
								block()
								clear(p)
								return len(p), nil
							}}, nil
					case "/dir":
						return &hookFile{close: closer, readdir: func(int) ([]os.FileInfo, error) {
							calls++
							switch calls {
							case 1:
								return []os.FileInfo{fakeInfo{name: "m1"}}, nil
							case 2:
								block()
								return []os.FileInfo{fakeInfo{name: "m2"}}, nil
							}
							return nil, io.EOF
						}}, nil
					case "/dir/m1", "/dir/m2":
						return bigPropsFile{&hookFile{}}, nil
					}
					return nil, errPass
				},
			}
			base := serve(t, &Handler{FileSystem: fs, Offload: newTestPool(t, 2).offload}, fibhttp.DefaultConfig())
			host := strings.TrimPrefix(base, "http://")
			request := "GET /file HTTP/1.1\r\nHost: " + host + "\r\n\r\n"
			if method == "PROPFIND" {
				request = "PROPFIND /dir HTTP/1.1\r\nHost: " + host + "\r\nDepth: 1\r\nContent-Length: 0\r\n\r\n"
			}
			conn := stalledConn(t, base, request)
			waitClosed(t, "the read", reading)
			_ = conn.Close()
			// Time for the server to see the connection go.
			time.Sleep(300 * time.Millisecond)
			openGate()
			waitClosed(t, "the file", closed)
		})
	}
}
