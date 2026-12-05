package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// project makes a module in a temporary directory and a home beside it.
func project(t *testing.T) (root, home string) {
	t.Helper()
	base := t.TempDir()
	root, home = filepath.Join(base, "proj"), filepath.Join(base, "home")
	for _, d := range []string{root, home, filepath.Join(root, "sub")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	gomod := "module example.com/proj\n\ngo 1.24\n\nrequire github.com/lesismal/fib v1.9.0\n"
	if err := os.WriteFile(filepath.Join(root, "go.mod"), []byte(gomod), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	return root, home
}

func runOK(t *testing.T, args ...string) string {
	t.Helper()
	var out, errOut strings.Builder
	if code := run(args, &out, &errOut); code != 0 {
		t.Fatalf("fibskills %s: exit %d\n%s%s", strings.Join(args, " "), code, out.String(), errOut.String())
	}
	return out.String()
}

func exists(t *testing.T, p string) bool {
	t.Helper()
	_, err := os.Stat(p)
	return err == nil
}

func read(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestInstallProject(t *testing.T) {
	root, _ := project(t)
	agents := filepath.Join(root, "AGENTS.md")
	if err := os.WriteFile(agents, []byte("# Agents\n\nOur rules.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// From a subdirectory: the module root is found. AGENTS.md is a sign of Codex.
	runOK(t, "install", "-dir", filepath.Join(root, "sub"))
	claude := filepath.Join(root, ".claude", "skills", "fib")
	shared := filepath.Join(root, ".agents", "skills", "fib")
	for _, p := range []string{
		filepath.Join(claude, "SKILL.md"), filepath.Join(claude, "references", "body.md"),
		filepath.Join(claude, "recipes", "main.go"), filepath.Join(claude, marker),
		filepath.Join(shared, "SKILL.md"),
	} {
		if !exists(t, p) {
			t.Errorf("%s missing", p)
		}
	}
	if exists(t, filepath.Join(root, "GEMINI.md")) {
		t.Error("GEMINI.md written for an agent the project shows no sign of")
	}
	text := read(t, agents)
	if !strings.HasPrefix(text, "# Agents\n\nOur rules.\n\n"+blockBegin) || !strings.Contains(text, ".agents/skills/fib/SKILL.md") {
		t.Fatalf("AGENTS.md:\n%s", text)
	}

	// Again: the block is replaced, not repeated.
	runOK(t, "update", "-dir", root)
	if n := strings.Count(read(t, agents), blockBegin); n != 1 {
		t.Fatalf("%d blocks after update", n)
	}
	if out := runOK(t, "list", "-dir", root); !strings.Contains(out, claude) || !strings.Contains(out, "requires fib v1.9.0") {
		t.Fatalf("list:\n%s", out)
	}

	runOK(t, "uninstall", "-dir", root)
	if exists(t, claude) || exists(t, shared) {
		t.Fatal("uninstall left a skill behind")
	}
	if got := read(t, agents); got != "# Agents\n\nOur rules.\n" {
		t.Fatalf("AGENTS.md after uninstall: %q", got)
	}
}

func TestInstallRefusesForeignDirectory(t *testing.T) {
	root, _ := project(t)
	mine := filepath.Join(root, ".claude", "skills", "fib")
	if err := os.MkdirAll(mine, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(mine, "SKILL.md"), []byte("mine"), 0o644); err != nil {
		t.Fatal(err)
	}
	var out, errOut strings.Builder
	if code := run([]string{"install", "-dir", root, "-agent", "claude"}, &out, &errOut); code == 0 {
		t.Fatal("install replaced a directory fibskills did not write")
	}
	if read(t, filepath.Join(mine, "SKILL.md")) != "mine" {
		t.Fatal("the foreign directory was changed")
	}
	// Uninstall leaves it too.
	runOK(t, "uninstall", "-dir", root)
	if !exists(t, filepath.Join(mine, "SKILL.md")) {
		t.Fatal("uninstall removed a directory fibskills did not write")
	}
	runOK(t, "install", "-dir", root, "-agent", "claude", "-force")
	if !exists(t, filepath.Join(mine, marker)) {
		t.Fatal("-force did not install")
	}
}

func TestInstallUserAndDryRun(t *testing.T) {
	root, home := project(t)
	out := runOK(t, "install", "-scope", "user", "-agent", "all", "-dir", root, "-dry-run")
	if !strings.Contains(out, "install ") || exists(t, filepath.Join(home, ".claude")) {
		t.Fatalf("dry run wrote, or said nothing:\n%s", out)
	}
	runOK(t, "install", "-scope", "user", "-agent", "all", "-dir", root)
	for _, p := range []string{
		filepath.Join(home, ".claude", "skills", "fib", "SKILL.md"),
		filepath.Join(home, ".codex", "skills", "fib", "SKILL.md"),
		filepath.Join(home, ".gemini", "skills", "fib", "SKILL.md"),
	} {
		if !exists(t, p) {
			t.Errorf("%s missing", p)
		}
	}
	if text := read(t, filepath.Join(home, ".gemini", "GEMINI.md")); !strings.Contains(text, filepath.ToSlash(filepath.Join(home, ".gemini", "skills"))+"/fib/SKILL.md") {
		t.Fatalf("GEMINI.md:\n%s", text)
	}
	if exists(t, filepath.Join(root, ".claude")) {
		t.Fatal("a user install wrote into the project")
	}
}

func TestUsageErrors(t *testing.T) {
	project(t)
	for _, args := range [][]string{
		nil, {"nope"}, {"install", "-agent", "vim"}, {"install", "-scope", "global"}, {"install", "extra"},
	} {
		var out, errOut strings.Builder
		if code := run(args, &out, &errOut); code != 2 {
			t.Errorf("fibskills %v: exit %d, want 2", args, code)
		}
	}
	if out := runOK(t, "version"); strings.TrimSpace(out) == "" {
		t.Fatal("no version")
	}
	if out := runOK(t, "help"); !strings.Contains(out, "install") {
		t.Fatal("no usage")
	}
}
