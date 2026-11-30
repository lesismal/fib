//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	fibhttp "github.com/lesismal/fib/http"
)

// TestLitmus runs litmus, the WebDAV conformance suite of the neon project,
// against a Handler: every suite on a MemFS, and on a Dir the suites that
// need no dead properties, which Dir does not keep. It runs only with
// FIB_WEBDAV_LITMUS=1 and litmus on the PATH, as the CI job that installs it
// sets up.
func TestLitmus(t *testing.T) {
	if os.Getenv("FIB_WEBDAV_LITMUS") != "1" {
		t.Skip("set FIB_WEBDAV_LITMUS=1, with litmus on the PATH, to run litmus")
	}
	bin, err := exec.LookPath("litmus")
	if err != nil {
		t.Fatal(err)
	}
	dir, err := NewDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dir.Close() })
	for _, tc := range []struct {
		name   string
		fs     FileSystem
		suites []string
	}{
		{"MemFS", NewMemFS(), []string{"basic", "copymove", "props", "locks", "http"}},
		{"Dir", dir, []string{"basic", "copymove", "http"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := serve(t, &Handler{FileSystem: tc.fs}, fibhttp.DefaultConfig())
			for _, suite := range tc.suites {
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
				cmd := exec.CommandContext(ctx, bin, base+"/")
				cmd.Dir = t.TempDir() // litmus writes debug.log where it runs
				cmd.Env = append(os.Environ(), "TESTS="+suite)
				out, err := cmd.CombinedOutput()
				cancel()
				if err != nil || strings.Contains(string(out), "FAIL") || !strings.Contains(string(out), "summary for `"+suite+"'") {
					t.Errorf("litmus %s: %v\n%s", suite, err, out)
					continue
				}
				for _, line := range strings.Split(string(out), "\n") {
					if strings.Contains(line, "summary for") {
						t.Log(strings.TrimSpace(line))
					}
				}
			}
		})
	}
}
