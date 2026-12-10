//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"bytes"
	"context"
	"crypto/rand"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	fibhttp "github.com/lesismal/fib/http"
)

// TestClients drives a Handler on a Dir and on a MemFS with real WebDAV
// clients: rclone's webdav backend (copy, check with download, listing,
// server-side copy and move, delete, purge) and cadaver, scripted (put, get,
// collections, properties, locks, copy, move, delete). It runs only with
// FIB_WEBDAV_CLIENTS=1 and both on the PATH, as the CI job that installs them
// sets up.
func TestClients(t *testing.T) {
	if os.Getenv("FIB_WEBDAV_CLIENTS") != "1" {
		t.Skip("set FIB_WEBDAV_CLIENTS=1, with rclone and cadaver on the PATH, to run real clients")
	}
	rclone, err := exec.LookPath("rclone")
	if err != nil {
		t.Fatal(err)
	}
	cadaver, err := exec.LookPath("cadaver")
	if err != nil {
		t.Fatal(err)
	}
	dir, err := NewDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dir.Close() })
	for _, tc := range []struct {
		name string
		fs   FileSystem
	}{{"Dir", dir}, {"MemFS", NewMemFS()}} {
		t.Run(tc.name, func(t *testing.T) {
			base := serve(t, &Handler{FileSystem: tc.fs}, fibhttp.DefaultConfig())
			t.Run("rclone", func(t *testing.T) { runRclone(t, rclone, base) })
			t.Run("cadaver", func(t *testing.T) { runCadaver(t, cadaver, base) })
		})
	}
}

// run runs a client with a deadline and returns its output.
func run(t *testing.T, stdin string, bin string, args ...string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Dir = t.TempDir()
	home := t.TempDir()
	// No user configuration: rclone's config file and cadaver's rc and
	// netrc are looked up under HOME.
	cmd.Env = append(os.Environ(), "HOME="+home, "RCLONE_CONFIG="+filepath.Join(home, "rclone.conf"))
	cmd.Stdin = strings.NewReader(stdin)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func runRclone(t *testing.T, bin, base string) {
	src := t.TempDir()
	big := make([]byte, 3<<20+17)
	_, _ = rand.Read(big)
	files := map[string][]byte{
		"a.txt":             []byte("a"),
		"empty":             nil,
		"space name.txt":    []byte("spaces"),
		"中文/名字.txt":         []byte("unicode"),
		"sub/big.bin":       big,
		"sub/deep/c.txt":    []byte("c"),
		"sub/deep/50%.html": []byte("<p>percent</p>"),
	}
	for name, data := range files {
		p := filepath.Join(src, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	remote := ":webdav,url='" + base + "/':"
	rc := func(args ...string) string {
		t.Helper()
		args = append(args, "-q", "--retries=1", "--low-level-retries=1", "--timeout=30s", "--contimeout=10s")
		out, err := run(t, "", bin, args...)
		if err != nil {
			t.Fatalf("rclone %s: %v\n%s", strings.Join(args, " "), err, out)
		}
		return out
	}

	rc("copy", src, remote+"dst")
	rc("check", "--download", src, remote+"dst")
	var want []string
	for name := range files {
		want = append(want, name)
	}
	sort.Strings(want)
	listed := strings.Split(strings.TrimSpace(rc("lsf", "-R", "--files-only", remote+"dst")), "\n")
	sort.Strings(listed)
	if strings.Join(listed, "\n") != strings.Join(want, "\n") {
		t.Fatalf("listing:\n%s\nwant:\n%s", strings.Join(listed, "\n"), strings.Join(want, "\n"))
	}
	if out := rc("cat", remote+"dst/space name.txt"); out != "spaces" {
		t.Fatalf("cat %q", out)
	}
	// Server-side copy and move (COPY and MOVE), of a file and a tree.
	rc("copyto", remote+"dst/a.txt", remote+"dst/a-copy.txt")
	rc("moveto", remote+"dst/a.txt", remote+"dst/moved/a.txt")
	rc("move", remote+"dst/sub/deep", remote+"dst/deep-moved")
	rc("copy", remote+"dst/deep-moved", remote+"dst/deep-copied")
	if out := rc("cat", remote+"dst/moved/a.txt"); out != "a" {
		t.Fatalf("moved file %q", out)
	}
	if out := rc("cat", remote+"dst/deep-copied/50%.html"); out != "<p>percent</p>" {
		t.Fatalf("copied tree %q", out)
	}
	// The big file, downloaded again.
	got := filepath.Join(t.TempDir(), "big")
	rc("copyto", remote+"dst/sub/big.bin", got)
	if data, err := os.ReadFile(got); err != nil || !bytes.Equal(data, big) {
		t.Fatalf("big file differs: %v", err)
	}
	rc("deletefile", remote+"dst/a-copy.txt")
	rc("mkdir", remote+"dst/newdir")
	rc("rmdir", remote+"dst/newdir")
	rc("purge", remote+"dst/sub")
	listed = strings.Split(strings.TrimSpace(rc("lsf", "-R", remote+"dst")), "\n")
	sort.Strings(listed)
	wantAfter := []string{
		"deep-copied/", "deep-copied/50%.html", "deep-copied/c.txt",
		"deep-moved/", "deep-moved/50%.html", "deep-moved/c.txt",
		"empty", "moved/", "moved/a.txt", "space name.txt", "中文/", "中文/名字.txt",
	}
	if strings.Join(listed, "\n") != strings.Join(wantAfter, "\n") {
		t.Fatalf("after changes:\n%s", strings.Join(listed, "\n"))
	}
	rc("purge", remote+"dst")
}

func runCadaver(t *testing.T, bin, base string) {
	local := t.TempDir()
	up := filepath.Join(local, "up.txt")
	if err := os.WriteFile(up, []byte("cadaver upload\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	down := filepath.Join(local, "down.txt")
	script := strings.Join([]string{
		"mkcol cad",
		"cd cad",
		"put " + up + " up.txt",
		"get up.txt " + down,
		"propset up.txt color red",
		"propget up.txt color",
		"propnames up.txt",
		"lock up.txt",
		"discover up.txt",
		"unlock up.txt",
		"copy up.txt copy.txt",
		"move copy.txt moved.txt",
		"ls",
		"propget moved.txt color",
		"rm up.txt",
		"cd ..",
		"rmcol cad",
		"ls",
		"quit",
	}, "\n") + "\n"
	out, err := run(t, script, bin, base+"/")
	if err != nil {
		t.Fatalf("cadaver: %v\n%s", err, out)
	}
	if data, err := os.ReadFile(down); err != nil || string(data) != "cadaver upload\n" {
		t.Fatalf("cadaver get %q %v\n%s", data, err, out)
	}
	// Clients differ in the spacing of their reports: Ubuntu 22.04's
	// cadaver (0.23.3) prints two spaces before "succeeded". Compare what
	// the words say, with their whitespace folded.
	flat := strings.Join(strings.Fields(out), " ")
	for _, want := range []string{
		"Creating `cad': succeeded.",
		"Uploading " + up + " to `/cad/up.txt':",
		"Setting property on `up.txt': succeeded.",
		"Value of color is: red",
		"Locking `up.txt': succeeded.",
		"Unlocking `up.txt': succeeded.",
		"Copying `/cad/up.txt' to `/cad/copy.txt': succeeded.",
		"Moving `/cad/copy.txt' to `/cad/moved.txt': succeeded.",
		"moved.txt",
		// Versions differ in how they name what they delete: Ubuntu's
		// cadaver gives the path, others the name as typed.
		"Deleting `up.txt': succeeded.|Deleting `/cad/up.txt': succeeded.",
		"Deleting collection `cad': succeeded.|Deleting collection `/cad/': succeeded.",
	} {
		found := false
		for _, alt := range strings.Split(want, "|") {
			found = found || strings.Contains(flat, strings.Join(strings.Fields(alt), " "))
		}
		if !found {
			t.Errorf("cadaver output lacks %q", want)
		}
	}
	if strings.Count(flat, "Value of color is: red") != 2 {
		t.Errorf("the property did not follow COPY and MOVE")
	}
	if strings.Contains(flat, "failed") || strings.Contains(flat, propsDir) || t.Failed() {
		t.Fatalf("cadaver output:\n%s", out)
	}
}
