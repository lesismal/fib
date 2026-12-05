// Command fibskills installs fib's agent skills, which teach a coding agent to
// write fib code that does not block and streams request bodies, and checks
// Go code for the mistakes they warn about.
//
//	go run github.com/lesismal/fib/cmd/fibskills@latest install
//
// Commands:
//
//	install    copy the skills where agents find them
//	update     reinstall every install found, from this version
//	uninstall  remove what install wrote, nothing else
//	list       show the installs found and their versions
//	check      report blocking calls and buffered bodies in fib handlers
//	version    print this version
//
// install, update, uninstall and list take:
//
//	-agent claude,codex,gemini|all   the agents (default: those found)
//	-scope project|user              the project (default) or the user's home
//	-dir DIR                         the project (default: the module around the working directory)
//
// Claude Code reads a skill from .claude/skills/fib. Codex and Gemini get a
// copy in .agents/skills/fib (~/.codex/skills/fib, ~/.gemini/skills/fib for
// the user) and a short block in AGENTS.md or GEMINI.md that points to it,
// between markers that update and uninstall replace or remove.
//
// check takes paths, ./... by default, and -tests to include _test.go files.
// It exits 1 when it reports anything.
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"runtime/debug"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

const usage = `usage: fibskills <command> [flags]

commands:
  install    copy the skills where agents find them
  update     reinstall every install found, from this version
  uninstall  remove what install wrote
  list       show the installs found and their versions
  check      report blocking calls and buffered bodies in fib handlers
  version    print this version

install/update/uninstall/list flags:
  -agent claude,codex,gemini|all   (default: those found)
  -scope project|user              (default: project)
  -dir DIR                         (default: the module around the working directory)
  -force                           install over a directory fibskills did not write
  -dry-run                         print what would change

check [-tests] [paths...]          (default: ./...)
`

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	cmd, args := args[0], args[1:]
	switch cmd {
	case "install", "update", "uninstall", "list":
		return runInstall(cmd, args, stdout, stderr)
	case "check":
		fset := flag.NewFlagSet("check", flag.ContinueOnError)
		fset.SetOutput(stderr)
		tests := fset.Bool("tests", false, "check _test.go files too")
		if err := fset.Parse(args); err != nil {
			return 2
		}
		paths := fset.Args()
		if len(paths) == 0 {
			paths = []string{"./..."}
		}
		findings, err := checkPaths(paths, *tests)
		if err != nil {
			fmt.Fprintln(stderr, "fibskills:", err)
			return 2
		}
		for _, f := range findings {
			fmt.Fprintln(stdout, f)
		}
		if len(findings) > 0 {
			fmt.Fprintf(stderr, "%d finding(s); see the fib skill's references/review.md\n", len(findings))
			return 1
		}
		return 0
	case "version":
		fmt.Fprintln(stdout, version())
		return 0
	case "help", "-h", "-help", "--help":
		fmt.Fprint(stdout, usage)
		return 0
	}
	fmt.Fprintf(stderr, "fibskills: unknown command %q\n%s", cmd, usage)
	return 2
}

// version is the fib module version this binary was built from, as go run
// pkg@version records it, or "devel" for a build from a checkout.
func version() string {
	if info, ok := debug.ReadBuildInfo(); ok {
		if v := info.Main.Version; v != "" && v != "(devel)" {
			return v
		}
	}
	return "devel"
}
