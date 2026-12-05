// Package skills holds the agent skills for writing code with fib: guidance a
// coding agent loads to keep fib handlers non-blocking and request bodies
// streamed. cmd/fibskills installs them into a project or a user's agent
// configuration.
//
// Each skill is a directory under the root of FS, named after the skill, with
// a SKILL.md and the files it refers to.
package skills

import (
	"embed"
	"io/fs"
)

//go:embed fib/SKILL.md fib/references fib/recipes/main.go
var files embed.FS

// FS returns the skills as a read-only file system: one directory per skill,
// such as fib/SKILL.md and fib/references/body.md.
func FS() fs.FS { return files }

// Names lists the skills in FS, in lexical order.
func Names() []string {
	entries, _ := fs.ReadDir(files, ".")
	var names []string
	for _, e := range entries {
		if e.IsDir() {
			names = append(names, e.Name())
		}
	}
	return names
}
