package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// finding is one thing check reports.
type finding struct {
	pos  token.Position
	rule string
	msg  string
}

func (f finding) String() string {
	return fmt.Sprintf("%s:%d:%d: [%s] %s", f.pos.Filename, f.pos.Line, f.pos.Column, f.rule, f.msg)
}

const (
	pathFib       = "github.com/lesismal/fib"
	pathHTTP      = "github.com/lesismal/fib/http"
	pathWebSocket = "github.com/lesismal/fib/websocket"
)

// checkPaths checks the Go files paths name: a file, a directory, or a
// directory followed by /... for everything under it. Directories whose names
// begin with . or _, vendor and testdata are skipped under /..., as the go
// command skips them.
func checkPaths(paths []string, tests bool) ([]finding, error) {
	var files []string
	for _, p := range paths {
		recursive := false
		// dir/... and, on Windows, dir\... walk the tree under dir.
		if rest, ok := strings.CutSuffix(p, "..."); ok &&
			(rest == "" || strings.HasSuffix(rest, "/") || strings.HasSuffix(rest, string(filepath.Separator))) {
			recursive = true
			p = strings.TrimRightFunc(rest, func(r rune) bool { return r == '/' || r == filepath.Separator })
			if p == "" {
				p = "."
			}
		}
		info, err := os.Stat(p)
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			files = append(files, p)
			continue
		}
		err = filepath.WalkDir(p, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				if path == p {
					return nil
				}
				name := d.Name()
				if !recursive || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") || name == "vendor" || name == "testdata" {
					return filepath.SkipDir
				}
				return nil
			}
			if strings.HasSuffix(path, ".go") && (tests || !strings.HasSuffix(path, "_test.go")) {
				files = append(files, path)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	var out []finding
	fset := token.NewFileSet()
	for _, file := range files {
		f, err := parser.ParseFile(fset, file, nil, parser.ParseComments|parser.SkipObjectResolution)
		if err != nil {
			return nil, err
		}
		out = append(out, checkFile(fset, f)...)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i].pos, out[j].pos
		if a.Filename != b.Filename {
			return a.Filename < b.Filename
		}
		if a.Line != b.Line {
			return a.Line < b.Line
		}
		return a.Column < b.Column
	})
	return out, nil
}

// fileChecker checks one file. It is syntactic: it knows a handler by its
// parameters' types and a call by its name, and does not follow calls.
type fileChecker struct {
	fset    *token.FileSet
	imports map[string]string // local name → path
	ignored map[int]bool      // lines a fibcheck:ignore comment covers
	out     []finding
	seen    map[string]bool
}

func checkFile(fset *token.FileSet, f *ast.File) []finding {
	c := &fileChecker{fset: fset, imports: map[string]string{}, ignored: map[int]bool{}, seen: map[string]bool{}}
	usesFib := false
	for _, imp := range f.Imports {
		path, _ := strconv.Unquote(imp.Path.Value)
		name := path[strings.LastIndex(path, "/")+1:]
		if imp.Name != nil {
			name = imp.Name.Name
		}
		c.imports[name] = path
		usesFib = usesFib || strings.HasPrefix(path, pathFib)
	}
	if !usesFib {
		return nil
	}
	for _, cg := range f.Comments {
		for _, cm := range cg.List {
			if strings.Contains(cm.Text, "fibcheck:ignore") {
				line := fset.Position(cm.Pos()).Line
				c.ignored[line], c.ignored[line+1] = true, true
			}
		}
	}
	ast.Inspect(f, func(n ast.Node) bool {
		switch fn := n.(type) {
		case *ast.FuncDecl:
			if fn.Body != nil && c.isHandler(fn.Type) {
				c.checkHandler(fn.Type, fn.Body, fn.Name.Name)
			}
		case *ast.FuncLit:
			if c.isHandler(fn.Type) {
				c.checkHandler(fn.Type, fn.Body, "")
			}
		}
		return true
	})
	return c.out
}

func (c *fileChecker) report(n ast.Node, rule, msg string) {
	pos := c.fset.Position(n.Pos())
	key := fmt.Sprint(n.Pos(), rule)
	if c.ignored[pos.Line] || c.seen[key] {
		return
	}
	c.seen[key] = true
	c.out = append(c.out, finding{pos: pos, rule: rule, msg: msg})
}

// isHandler reports whether a function runs on a fib worker: it takes a
// fibhttp *Context or *Tunnel, or a fib or websocket *Connection.
func (c *fileChecker) isHandler(ft *ast.FuncType) bool {
	for _, p := range ft.Params.List {
		star, ok := p.Type.(*ast.StarExpr)
		if !ok {
			continue
		}
		sel, ok := star.X.(*ast.SelectorExpr)
		if !ok {
			continue
		}
		x, ok := sel.X.(*ast.Ident)
		if !ok {
			continue
		}
		switch c.imports[x.Name] {
		case pathHTTP:
			if sel.Sel.Name == "Context" || sel.Sel.Name == "Tunnel" {
				return true
			}
		case pathFib, pathWebSocket:
			if sel.Sel.Name == "Connection" {
				return true
			}
		}
	}
	return false
}

// offWorker names the calls whose function arguments run somewhere other than
// the caller's worker: a goroutine, a pool, a timer.
var offWorker = map[string]bool{
	"Go": true, "TryGo": true, "GoTask": true, "Async": true, "Hand": true,
	"TryHand": true, "AfterFunc": true, "Post": true,
}

// dataCallbacks names the calls whose callback gets borrowed bytes.
var dataCallbacks = map[string]bool{
	"OnBody": true, "OnFrame": true, "OnMessage": true, "OnData": true, "OnTunnelData": true,
}

func (c *fileChecker) checkHandler(ft *ast.FuncType, body *ast.BlockStmt, name string) {
	// Whole-body facts: holds and how the body is read, wherever they are.
	var retains []ast.Node
	releases, bodyChecked := 0, false
	var bodyCalls []ast.Node
	ast.Inspect(body, func(n ast.Node) bool {
		if lit, ok := n.(*ast.FuncLit); ok && c.isHandler(lit.Type) {
			return false // checked on its own
		}
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		switch sel.Sel.Name {
		case "Retain":
			retains = append(retains, sel)
		case "Release", "Async":
			releases++
		case "RequestBody", "BodyComplete", "OnBody", "SaveBody", "SpliceBody":
			bodyChecked = true
		case "Body":
			bodyCalls = append(bodyCalls, sel)
		}
		return true
	})
	if len(retains) > 0 && releases == 0 {
		c.report(retains[0], "retain", "Retain with no Release in this function: one Release per Retain, on every path")
	}
	if !bodyChecked {
		for _, b := range bodyCalls {
			if c.isContextBodyCall(b.(*ast.SelectorExpr), body) {
				c.report(b, "body", "Body() is nil for a streamed body: check RequestBody() first or use OnBody")
			}
		}
	}
	if name == "OnData" || name == "OnTunnelData" || name == "OnMessage" || name == "OnFrame" {
		c.checkKeep(ft, body)
	}
	c.walkWorker(body)
}

// isContextBodyCall reports whether sel is x.Body() called with no
// arguments, which on a Context is the whole body or nil.
func (c *fileChecker) isContextBodyCall(sel *ast.SelectorExpr, root ast.Node) bool {
	found := false
	ast.Inspect(root, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok && call.Fun == sel && len(call.Args) == 0 {
			found = true
		}
		return !found
	})
	return found
}

// walkWorker reports what blocks in code that runs on the worker: n, less the
// goroutines and pool tasks it starts and the handlers it defines.
func (c *fileChecker) walkWorker(n ast.Node) {
	ast.Inspect(n, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.GoStmt:
			return false
		case *ast.FuncLit:
			return !c.isHandler(x.Type)
		case *ast.SelectStmt:
			hasDefault := false
			for _, s := range x.Body.List {
				if s.(*ast.CommClause).Comm == nil {
					hasDefault = true
				}
			}
			for _, s := range x.Body.List {
				cc := s.(*ast.CommClause)
				if !hasDefault && cc.Comm != nil {
					c.checkComm(cc.Comm)
				}
				for _, st := range cc.Body {
					c.walkWorker(st)
				}
			}
			return false
		case *ast.SendStmt:
			c.report(x, "chan", "a channel send waits for a receiver or room: use a callback or a select with default")
		case *ast.UnaryExpr:
			if x.Op == token.ARROW {
				c.checkRecv(x)
			}
		case *ast.CompositeLit:
			if c.isPkgSel(x.Type, "net/http", "Client") {
				c.report(x, "nethttp", "net/http's Client blocks: use fibhttp.Client.Do with a callback")
			}
		case *ast.SelectorExpr:
			if c.isPkgSel(x, "net/http", "DefaultClient") {
				c.report(x, "nethttp", "net/http's Client blocks: use fibhttp.Client.Do with a callback")
			}
		case *ast.CallExpr:
			return c.checkCall(x)
		}
		return true
	})
}

func (c *fileChecker) checkComm(s ast.Stmt) {
	switch s := s.(type) {
	case *ast.SendStmt:
		c.report(s, "chan", "a select without default waits: add default, or use a callback")
	case *ast.ExprStmt:
		if u, ok := s.X.(*ast.UnaryExpr); ok {
			c.checkRecv(u)
		}
	case *ast.AssignStmt:
		for _, r := range s.Rhs {
			if u, ok := r.(*ast.UnaryExpr); ok && u.Op == token.ARROW {
				c.checkRecv(u)
			}
		}
	}
}

func (c *fileChecker) checkRecv(u *ast.UnaryExpr) {
	if call, ok := u.X.(*ast.CallExpr); ok && (c.isPkgSel(call.Fun, "time", "After") || c.isPkgSel(call.Fun, "time", "Tick")) {
		c.report(u, "sleep", "waiting on a timer holds the worker: Retain and answer from time.AfterFunc")
		return
	}
	c.report(u, "chan", "a channel receive waits: use a callback, or a select with default")
}

// checkCall reports a blocking call and says whether to look inside its
// arguments: not into the functions it runs elsewhere.
func (c *fileChecker) checkCall(call *ast.CallExpr) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return true
	}
	name := sel.Sel.Name
	switch {
	case c.isPkgSel(sel, "time", "Sleep") || c.isPkgSel(sel, "time", "Tick"):
		c.report(call, "sleep", "sleeping holds the worker: Retain, return, and answer from time.AfterFunc")
	case name == "Wait":
		c.report(call, "wait", "Wait holds the worker: take a callback, count with an atomic, answer from the last one")
	case c.isPkgSel(sel, "net/http", "Get"), c.isPkgSel(sel, "net/http", "Post"),
		c.isPkgSel(sel, "net/http", "Head"), c.isPkgSel(sel, "net/http", "PostForm"):
		c.report(call, "nethttp", "net/http's client blocks: use fibhttp.Client.Do with a callback")
	case c.isPkgSel(sel, "io", "ReadAll"), c.isPkgSel(sel, "io/ioutil", "ReadAll"),
		c.isPkgSel(sel, "encoding/json", "NewDecoder"), c.isPkgSel(sel, "bufio", "NewReader"),
		c.isPkgSel(sel, "bufio", "NewScanner"), c.isPkgSel(sel, "io", "Copy"):
		for _, a := range call.Args {
			if mentionsBody(a) {
				c.report(call, "readall", "reading a whole body: a streamed body's Read never waits; use OnBody, or Body() when RequestBody() is nil")
				break
			}
		}
	case name == "Go" && len(call.Args) == 1 && runsFunc(call.Args[0]):
		c.report(call, "poolgo", "Go waits when the pool is full: use TryGo and answer 503 when it fails")
	}
	if dataCallbacks[name] {
		for _, a := range call.Args {
			if lit, ok := a.(*ast.FuncLit); ok {
				c.checkKeep(lit.Type, lit.Body)
			}
		}
	}
	if offWorker[name] {
		for _, a := range call.Args {
			if _, isLit := a.(*ast.FuncLit); !isLit {
				c.walkWorker(a)
			}
		}
		return false
	}
	return true
}

// runsFunc reports whether a submitted argument is a function to run: a
// literal, or what c.Async returns.
func runsFunc(e ast.Expr) bool {
	switch e := e.(type) {
	case *ast.FuncLit:
		return true
	case *ast.CallExpr:
		if s, ok := e.Fun.(*ast.SelectorExpr); ok && s.Sel.Name == "Async" {
			return true
		}
	}
	return false
}

func mentionsBody(e ast.Expr) bool {
	found := false
	ast.Inspect(e, func(n ast.Node) bool {
		if s, ok := n.(*ast.SelectorExpr); ok && s.Sel.Name == "Body" {
			found = true
		}
		return !found
	})
	return found
}

// isPkgSel reports whether e is pkg.name for the package imported from path.
func (c *fileChecker) isPkgSel(e ast.Expr, path, name string) bool {
	sel, ok := e.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != name {
		return false
	}
	x, ok := sel.X.(*ast.Ident)
	return ok && c.imports[x.Name] == path
}

// checkKeep reports a callback's borrowed bytes kept past the call: stored in
// a variable from outside, appended as a slice, or sent on a channel.
func (c *fileChecker) checkKeep(ft *ast.FuncType, body *ast.BlockStmt) {
	params := map[string]bool{}
	for _, p := range ft.Params.List {
		if arr, ok := p.Type.(*ast.ArrayType); ok && arr.Len == nil {
			if id, ok := arr.Elt.(*ast.Ident); ok && id.Name == "byte" {
				for _, n := range p.Names {
					params[n.Name] = true
				}
			}
		}
	}
	if len(params) == 0 {
		return
	}
	isParam := func(e ast.Expr) bool {
		id, ok := e.(*ast.Ident)
		return ok && params[id.Name]
	}
	const msg = "the callback's bytes are reused after it returns: keep a copy, append([]byte(nil), data...)"
	ast.Inspect(body, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.FuncLit:
			return false
		case *ast.AssignStmt:
			if x.Tok != token.ASSIGN {
				return true
			}
			for i, r := range x.Rhs {
				if isParam(r) && i < len(x.Lhs) {
					c.report(x, "keepdata", msg)
				}
			}
		case *ast.SendStmt:
			if isParam(x.Value) {
				c.report(x, "keepdata", msg)
			}
		case *ast.CallExpr:
			if id, ok := x.Fun.(*ast.Ident); ok && id.Name == "append" && x.Ellipsis == token.NoPos {
				for _, a := range x.Args[1:] {
					if isParam(a) {
						c.report(x, "keepdata", msg)
					}
				}
			}
		}
		return true
	})
}
