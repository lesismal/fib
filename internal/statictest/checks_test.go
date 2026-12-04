//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package statictest

import (
	"fmt"
	stdhttp "net/http"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
)

func (tb *fatalTB) Fatalf(format string, args ...any) {
	tb.msg = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

// Error records what checkConcurrent reports; it may be called once the
// goroutines it waited for are done, never from two at once.
func (tb *fatalTB) Error(args ...any) { tb.msg = fmt.Sprint(args...) }

// fails runs check with a fatalTB and returns what it reported.
func fails(t *testing.T, check func(tb testing.TB)) string {
	tb := &fatalTB{TB: t}
	done := make(chan struct{})
	go func() {
		defer close(done)
		check(tb)
	}()
	<-done
	return tb.msg
}

// fakeFiles are files like Setup's, small enough to serve from memory.
func fakeFiles() Files {
	big := make([]byte, 4<<20)
	for i := range big {
		big[i] = byte(i * 7)
	}
	return Files{"small.txt": []byte("hello\n"), "empty.txt": {}, "big.bin": big}
}

// fakeServer answers what checkRoute and checkConcurrent ask as Handler's
// routes do.
func fakeServer(files Files) Fetch {
	return func(method, path string, header map[string]string) (int, stdhttp.Header, []byte) {
		_, name, _ := strings.Cut(strings.TrimPrefix(path, "/"), "/")
		data, ok := files[name]
		if !ok {
			return stdhttp.StatusNotFound, stdhttp.Header{}, nil
		}
		h := stdhttp.Header{"Content-Length": {strconv.Itoa(len(data))}, "Last-Modified": {"then"}, "Etag": {`"e"`}}
		switch {
		case method == stdhttp.MethodHead:
			return stdhttp.StatusOK, h, nil
		case header["If-Modified-Since"] != "" || header["If-None-Match"] != "":
			return stdhttp.StatusNotModified, h, nil
		case header["Range"] == "":
			return stdhttp.StatusOK, h, data
		}
		spec := strings.TrimPrefix(header["Range"], "bytes=")
		if strings.Contains(spec, ",") {
			h.Set("Content-Type", "multipart/byteranges; boundary=x")
			return stdhttp.StatusPartialContent, h, append(append([]byte(nil), data[0:10]...), data[20:30]...)
		}
		first, last, _ := strings.Cut(spec, "-")
		from, to := 0, len(data)-1
		if first == "" {
			n, _ := strconv.Atoi(last)
			from = len(data) - n
		} else {
			from, _ = strconv.Atoi(first)
			if last != "" {
				to, _ = strconv.Atoi(last)
			}
		}
		if from >= len(data) {
			return stdhttp.StatusRequestedRangeNotSatisfiable, h, nil
		}
		h.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", from, to, len(data)))
		return stdhttp.StatusPartialContent, h, data[from : to+1]
	}
}

// breakCall is fetch with its call number k answered wrong by spoil.
func breakCall(fetch Fetch, k int, spoil func(status int, h stdhttp.Header, body []byte) (int, stdhttp.Header, []byte)) Fetch {
	var mu sync.Mutex
	n := 0
	return func(method, path string, header map[string]string) (int, stdhttp.Header, []byte) {
		status, h, body := fetch(method, path, header)
		mu.Lock()
		this := n
		n++
		mu.Unlock()
		if this == k {
			return spoil(status, h, body)
		}
		return status, h, body
	}
}

// The checks pass on a server that answers as Handler does, and each one
// fails when the answer it looks at is wrong.
func TestChecksFailOnWrongAnswers(t *testing.T) {
	files := fakeFiles()
	good := fakeServer(files)
	for _, route := range []string{"cache", "copy"} {
		if msg := fails(t, func(tb testing.TB) { checkRoute(tb, good, files, route) }); msg != "" {
			t.Fatalf("%s: a good server failed: %s", route, msg)
		}
	}
	if msg := fails(t, func(tb testing.TB) { checkConcurrent(tb, good, files) }); msg != "" {
		t.Fatalf("concurrent: a good server failed: %s", msg)
	}

	wrongStatus := func(int, stdhttp.Header, []byte) (int, stdhttp.Header, []byte) {
		return stdhttp.StatusTeapot, stdhttp.Header{}, nil
	}
	noHeaders := func(status int, _ stdhttp.Header, body []byte) (int, stdhttp.Header, []byte) {
		return status, stdhttp.Header{}, body
	}
	// The files, the missing one, HEAD, six ranges, HEAD again and the two
	// conditional requests.
	calls := len(files) + 1 + 1 + 6 + 1 + 2
	for k := 0; k < calls; k++ {
		if msg := fails(t, func(tb testing.TB) { checkRoute(tb, breakCall(good, k, wrongStatus), files, "cache") }); msg == "" {
			t.Errorf("call %d answered 418 went unnoticed", k)
		}
		fails(t, func(tb testing.TB) { checkRoute(tb, breakCall(good, k, noHeaders), files, "cache") })
	}
	if msg := fails(t, func(tb testing.TB) { checkConcurrent(tb, breakCall(good, 0, wrongStatus), files) }); msg == "" {
		t.Error("a concurrent download answered 418 went unnoticed")
	}
}

// noDirTB is a fatalTB whose TempDir is not there.
type noDirTB struct {
	*fatalTB
	dir string
}

func (tb noDirTB) TempDir() string { return tb.dir }

// Setup fails the test when it cannot write its files.
func TestSetupWithoutADirectory(t *testing.T) {
	tb := noDirTB{&fatalTB{TB: t}, filepath.Join(t.TempDir(), "missing")}
	done := make(chan struct{})
	go func() {
		defer close(done)
		Setup(tb)
	}()
	<-done
	if tb.msg == "" {
		t.Fatal("Setup wrote its files into a directory that is not there")
	}
}
