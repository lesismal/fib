package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/lesismal/fib/skills"
)

// marker is the file install leaves in every skill directory it writes: its
// version, and the proof that the directory is fibskills' to replace or
// remove.
const marker = ".fibskills"

const (
	blockBegin = "<!-- fibskills:begin -->"
	blockEnd   = "<!-- fibskills:end -->"
)

var agentNames = []string{"claude", "codex", "gemini"}

// target is one place an agent finds the skills: the directory the skills
// are copied under, and the instructions file that points to them, if the
// agent needs one.
type target struct {
	agent string
	dir   string // holds one directory per skill
	note  string // AGENTS.md or GEMINI.md, or ""
	// ref is how note names dir: relative to the project, or absolute.
	ref string
}

func targets(agent, scope, root, home string) target {
	switch scope {
	case "user":
		switch agent {
		case "claude":
			return target{agent: agent, dir: filepath.Join(home, ".claude", "skills")}
		case "codex":
			d := filepath.Join(home, ".codex", "skills")
			return target{agent: agent, dir: d, note: filepath.Join(home, ".codex", "AGENTS.md"), ref: filepath.ToSlash(d)}
		default:
			d := filepath.Join(home, ".gemini", "skills")
			return target{agent: agent, dir: d, note: filepath.Join(home, ".gemini", "GEMINI.md"), ref: filepath.ToSlash(d)}
		}
	default:
		switch agent {
		case "claude":
			return target{agent: agent, dir: filepath.Join(root, ".claude", "skills")}
		case "codex":
			return target{agent: agent, dir: filepath.Join(root, ".agents", "skills"), note: filepath.Join(root, "AGENTS.md"), ref: ".agents/skills"}
		default:
			return target{agent: agent, dir: filepath.Join(root, ".agents", "skills"), note: filepath.Join(root, "GEMINI.md"), ref: ".agents/skills"}
		}
	}
}

type installer struct {
	out     io.Writer
	dryRun  bool
	force   bool
	version string
}

func runInstall(cmd string, args []string, stdout, stderr io.Writer) int {
	fset := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fset.SetOutput(stderr)
	agentFlag := fset.String("agent", "", "claude,codex,gemini or all (default: those found)")
	scope := fset.String("scope", "project", "project or user")
	dir := fset.String("dir", "", "the project (default: the module around the working directory)")
	force := fset.Bool("force", false, "install over a directory fibskills did not write")
	dryRun := fset.Bool("dry-run", false, "print what would change, change nothing")
	if err := fset.Parse(args); err != nil {
		return 2
	}
	if fset.NArg() > 0 {
		fmt.Fprintf(stderr, "fibskills %s: unexpected argument %q\n", cmd, fset.Arg(0))
		return 2
	}
	if *scope != "project" && *scope != "user" {
		fmt.Fprintf(stderr, "fibskills: -scope is project or user, not %q\n", *scope)
		return 2
	}
	root, home, err := places(*dir)
	if err != nil {
		fmt.Fprintln(stderr, "fibskills:", err)
		return 2
	}
	agents, err := pickAgents(*agentFlag, cmd, *scope, root, home)
	if err != nil {
		fmt.Fprintln(stderr, "fibskills:", err)
		return 2
	}
	in := &installer{out: stdout, dryRun: *dryRun, force: *force, version: version()}
	var ts []target
	for _, a := range agents {
		ts = append(ts, targets(a, *scope, root, home))
	}
	switch cmd {
	case "install":
		err = in.install(ts)
	case "update":
		err = in.install(installed(ts))
	case "uninstall":
		err = in.uninstall(ts)
	case "list":
		in.list(ts, root)
	}
	if err != nil {
		fmt.Fprintln(stderr, "fibskills:", err)
		return 1
	}
	return 0
}

// places finds the project, the nearest directory at or above dir (the
// working directory by default) holding a go.mod, or dir itself, and the
// user's home.
func places(dir string) (root, home string, err error) {
	if dir == "" {
		if dir, err = os.Getwd(); err != nil {
			return "", "", err
		}
	}
	if dir, err = filepath.Abs(dir); err != nil {
		return "", "", err
	}
	root = dir
	for d := dir; ; {
		if _, err := os.Stat(filepath.Join(d, "go.mod")); err == nil {
			root = d
			break
		}
		parent := filepath.Dir(d)
		if parent == d {
			break
		}
		d = parent
	}
	home, err = os.UserHomeDir()
	return root, home, err
}

// pickAgents reads -agent. Without it, install picks the agents the project
// (or home) shows signs of, Claude Code at least; the other commands look at
// all of them.
func pickAgents(flagValue, cmd, scope, root, home string) ([]string, error) {
	switch flagValue {
	case "all":
		return agentNames, nil
	case "":
		if cmd != "install" {
			return agentNames, nil
		}
		found := []string{"claude"}
		signs := map[string]string{"codex": filepath.Join(root, "AGENTS.md"), "gemini": filepath.Join(root, "GEMINI.md")}
		if scope == "user" {
			signs = map[string]string{"codex": filepath.Join(home, ".codex"), "gemini": filepath.Join(home, ".gemini")}
		}
		for _, a := range []string{"codex", "gemini"} {
			if _, err := os.Stat(signs[a]); err == nil {
				found = append(found, a)
			}
		}
		return found, nil
	}
	var out []string
	for _, a := range strings.Split(flagValue, ",") {
		a = strings.TrimSpace(a)
		ok := false
		for _, known := range agentNames {
			ok = ok || a == known
		}
		if !ok {
			return nil, fmt.Errorf("unknown agent %q: want claude, codex, gemini or all", a)
		}
		out = append(out, a)
	}
	return out, nil
}

// installed keeps the targets that hold an install of any skill.
func installed(ts []target) []target {
	var out []target
	for _, t := range ts {
		for _, name := range skills.Names() {
			if _, err := os.Stat(filepath.Join(t.dir, name, marker)); err == nil {
				out = append(out, t)
				break
			}
		}
	}
	return out
}

func (in *installer) install(ts []target) error {
	if len(ts) == 0 {
		fmt.Fprintln(in.out, "nothing installed here; run fibskills install")
		return nil
	}
	done := map[string]bool{} // codex and gemini share a project's .agents/skills
	for _, t := range ts {
		for _, name := range skills.Names() {
			dest := filepath.Join(t.dir, name)
			if !done[dest] {
				if err := in.copySkill(name, dest); err != nil {
					return err
				}
				done[dest] = true
			}
			if t.note != "" {
				if err := in.writeBlock(t.note, block(t.ref)); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (in *installer) copySkill(name, dest string) error {
	if _, err := os.Stat(dest); err == nil {
		if _, err := os.Stat(filepath.Join(dest, marker)); err != nil && !in.force {
			return fmt.Errorf("%s exists and was not written by fibskills; move it away or pass -force", dest)
		}
		if !in.dryRun {
			if err := os.RemoveAll(dest); err != nil {
				return err
			}
		}
	}
	fmt.Fprintf(in.out, "install %s (%s)\n", dest, in.version)
	if in.dryRun {
		return nil
	}
	sub, err := fs.Sub(skills.FS(), name)
	if err != nil {
		return err
	}
	err = fs.WalkDir(sub, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		to := filepath.Join(dest, filepath.FromSlash(p))
		if d.IsDir() {
			return os.MkdirAll(to, 0o755)
		}
		b, err := fs.ReadFile(sub, p)
		if err != nil {
			return err
		}
		return os.WriteFile(to, b, 0o644)
	})
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dest, marker), []byte("version "+in.version+"\n"), 0o644)
}

// block is what an instructions file gets: where the skill is and when to
// read it.
func block(ref string) string {
	return blockBegin + "\n" +
		"## fib\n\n" +
		"Code here uses github.com/lesismal/fib. Before writing, changing or reviewing code that uses it,\n" +
		"read `" + ref + "/fib/SKILL.md` and follow it; read its references only as the task needs them.\n" +
		blockEnd + "\n"
}

// writeBlock puts b in file in place of a block written before, or at its
// end, creating the file if needed.
func (in *installer) writeBlock(file, b string) error {
	old, err := os.ReadFile(file)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	text := string(old)
	next, found := replaceBlock(text, b)
	if !found {
		if text != "" && !strings.HasSuffix(text, "\n") {
			text += "\n"
		}
		if text != "" {
			text += "\n"
		}
		next = text + b
	}
	if next == string(old) {
		return nil
	}
	fmt.Fprintf(in.out, "update %s\n", file)
	if in.dryRun {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		return err
	}
	return os.WriteFile(file, []byte(next), 0o644)
}

// replaceBlock replaces the marked block in text with b, which may be empty
// to remove it, and reports whether there was one.
func replaceBlock(text, b string) (string, bool) {
	i := strings.Index(text, blockBegin)
	if i < 0 {
		return text, false
	}
	j := strings.Index(text[i:], blockEnd)
	if j < 0 {
		return text, false
	}
	end := i + j + len(blockEnd)
	if end < len(text) && text[end] == '\n' {
		end++
	}
	if b == "" {
		// Take the blank line writeBlock put before it as well.
		start := i
		if strings.HasSuffix(text[:start], "\n\n") {
			start--
		}
		return text[:start] + text[end:], true
	}
	return text[:i] + b + text[end:], true
}

func (in *installer) uninstall(ts []target) error {
	done := map[string]bool{}
	for _, t := range ts {
		for _, name := range skills.Names() {
			dest := filepath.Join(t.dir, name)
			if !done[dest] {
				done[dest] = true
				if _, err := os.Stat(filepath.Join(dest, marker)); err == nil {
					fmt.Fprintf(in.out, "remove %s\n", dest)
					if !in.dryRun {
						if err := os.RemoveAll(dest); err != nil {
							return err
						}
					}
				}
			}
		}
		if t.note == "" {
			continue
		}
		old, err := os.ReadFile(t.note)
		if err != nil {
			continue
		}
		if next, found := replaceBlock(string(old), ""); found {
			fmt.Fprintf(in.out, "update %s\n", t.note)
			if !in.dryRun {
				if err := os.WriteFile(t.note, []byte(next), 0o644); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (in *installer) list(ts []target, root string) {
	want := moduleFibVersion(root)
	seen := map[string]bool{}
	listed := false
	for _, t := range ts {
		for _, name := range skills.Names() {
			dest := filepath.Join(t.dir, name)
			if seen[dest] {
				continue
			}
			seen[dest] = true
			b, err := os.ReadFile(filepath.Join(dest, marker))
			if err != nil {
				continue
			}
			listed = true
			v := strings.TrimSpace(strings.TrimPrefix(string(b), "version "))
			line := fmt.Sprintf("%-7s %s %s", t.agent, dest, v)
			if want != "" && v != "devel" && v != want {
				line += fmt.Sprintf("  (the module requires fib %s: run fibskills@%s update)", want, want)
			}
			fmt.Fprintln(in.out, line)
		}
	}
	if !listed {
		fmt.Fprintln(in.out, "no installs found")
	}
	fmt.Fprintf(in.out, "this fibskills: %s\n", in.version)
	if want != "" {
		fmt.Fprintf(in.out, "%s requires fib %s\n", filepath.Join(root, "go.mod"), want)
	}
}

// moduleFibVersion reads the fib version root's go.mod requires, or "".
func moduleFibVersion(root string) string {
	f, err := os.Open(filepath.Join(root, "go.mod"))
	if err != nil {
		return ""
	}
	defer f.Close()
	var found []string
	s := bufio.NewScanner(f)
	for s.Scan() {
		fields := strings.Fields(strings.TrimPrefix(strings.TrimSpace(s.Text()), "require "))
		if len(fields) >= 2 && fields[0] == "github.com/lesismal/fib" {
			found = append(found, fields[1])
		}
	}
	sort.Strings(found)
	if len(found) == 0 {
		return ""
	}
	return found[len(found)-1]
}
