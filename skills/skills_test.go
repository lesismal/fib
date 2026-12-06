package skills

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestNamesAndFS(t *testing.T) {
	names := Names()
	if len(names) != 1 || names[0] != "fib" {
		t.Fatalf("Names() = %v, want [fib]", names)
	}
	for _, p := range []string{"fib/SKILL.md", "fib/references/body.md", "fib/recipes/main.go"} {
		if _, err := fs.Stat(FS(), p); err != nil {
			t.Errorf("%s: %v", p, err)
		}
	}
	if _, err := fs.Stat(FS(), "fib/recipes/main_test.go"); err == nil {
		t.Error("the recipes' test is installed with the skill")
	}
}

// Every file the skill holds stays small: an agent reads them into its
// context, so each one is a budget. SKILL.md is read whenever the skill is
// used, the rest only when the task needs them.
func TestSizes(t *testing.T) {
	limits := map[string]int{"fib/SKILL.md": 7 << 10, "fib/recipes/main.go": 16 << 10}
	err := fs.WalkDir(FS(), ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, _ := fs.ReadFile(FS(), p)
		limit, ok := limits[p]
		if !ok {
			limit = 7 << 10
		}
		if len(b) > limit {
			t.Errorf("%s is %d bytes, over its budget of %d", p, len(b), limit)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// SKILL.md starts with the front matter agents read: a name matching its
// directory, and a description short enough to sit in every context.
func TestFrontMatter(t *testing.T) {
	b, err := fs.ReadFile(FS(), "fib/SKILL.md")
	if err != nil {
		t.Fatal(err)
	}
	// A Windows checkout may hold the file with CRLF line ends.
	text := strings.ReplaceAll(string(b), "\r\n", "\n")
	if !strings.HasPrefix(text, "---\n") {
		t.Fatal("SKILL.md has no front matter")
	}
	end := strings.Index(text[4:], "\n---\n")
	if end < 0 {
		t.Fatal("SKILL.md's front matter is not closed")
	}
	fields := map[string]string{}
	for _, line := range strings.Split(text[4:4+end], "\n") {
		k, v, ok := strings.Cut(line, ": ")
		if ok {
			fields[k] = v
		}
	}
	if fields["name"] != "fib" {
		t.Errorf("name = %q, want fib", fields["name"])
	}
	if d := fields["description"]; d == "" || len(d) > 600 {
		t.Errorf("description is %d bytes: want 1 to 600", len(d))
	}
}

// api is what fib exports: package-level names by package, and the fields
// and methods of every exported type, by type name, whatever its package.
type api struct {
	pkgs    map[string]map[string]bool
	members map[string]map[string]bool
	// open types embed a type from outside fib, whose members are not known
	// here, such as ClientResponse's *net/http.Response.
	open    map[string]bool
	aliases map[string]string
}

// The packages the skill names, by the name it calls them.
var pkgDirs = map[string][]string{
	"fib":       {".", "core"},
	"fibhttp":   {"http"},
	"http3":     {"http3"},
	"taskpool":  {"taskpool"},
	"websocket": {"websocket"},
	"grpc":      {"grpc"},
	"sidepool":  {"sidepool"},
	"reqbody":   {"internal/reqbody"},
}

func loadAPI(t *testing.T) *api {
	t.Helper()
	a := &api{pkgs: map[string]map[string]bool{}, members: map[string]map[string]bool{},
		open: map[string]bool{}, aliases: map[string]string{}}
	member := func(typ, name string) {
		if a.members[typ] == nil {
			a.members[typ] = map[string]bool{}
		}
		a.members[typ][name] = true
	}
	for pkg, dirs := range pkgDirs {
		a.pkgs[pkg] = map[string]bool{}
		for _, dir := range dirs {
			files, _ := filepath.Glob(filepath.Join("..", dir, "*.go"))
			for _, file := range files {
				if strings.HasSuffix(file, "_test.go") {
					continue
				}
				f, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.SkipObjectResolution)
				if err != nil {
					t.Fatal(err)
				}
				for _, decl := range f.Decls {
					switch d := decl.(type) {
					case *ast.FuncDecl:
						if d.Recv == nil {
							a.pkgs[pkg][d.Name.Name] = true
							continue
						}
						typ := d.Recv.List[0].Type
						if s, ok := typ.(*ast.StarExpr); ok {
							typ = s.X
						}
						if id, ok := typ.(*ast.Ident); ok {
							member(id.Name, d.Name.Name)
						}
					case *ast.GenDecl:
						for _, spec := range d.Specs {
							switch s := spec.(type) {
							case *ast.ValueSpec:
								for _, n := range s.Names {
									a.pkgs[pkg][n.Name] = true
								}
							case *ast.TypeSpec:
								a.pkgs[pkg][s.Name.Name] = true
								if s.Assign != 0 {
									if sel, ok := s.Type.(*ast.SelectorExpr); ok {
										a.aliases[s.Name.Name] = sel.Sel.Name
									}
								}
								st, ok := s.Type.(*ast.StructType)
								if !ok {
									continue
								}
								for _, f := range st.Fields.List {
									for _, n := range f.Names {
										member(s.Name.Name, n.Name)
									}
									if len(f.Names) == 0 {
										ft := f.Type
										if s, ok := ft.(*ast.StarExpr); ok {
											ft = s.X
										}
										if sel, ok := ft.(*ast.SelectorExpr); ok {
											if x, ok := sel.X.(*ast.Ident); ok && x.Name != "fib" && x.Name != "core" {
												a.open[s.Name.Name] = true
											}
										}
									}
								}
							}
						}
					}
				}
			}
		}
	}
	return a
}

func (a *api) hasMember(typ, name string) (known, ok bool) {
	if target, isAlias := a.aliases[typ]; isAlias {
		typ = target
	}
	m, known := a.members[typ]
	if !known {
		return false, false
	}
	return true, m[name] || a.open[typ]
}

// The variables the skill's code calls by these names hold these types.
var receivers = map[string]string{
	"c": "Context", "resp": "ClientResponse", "body": "BodyWriter", "client": "Client",
	"jobs": "TaskPool", "pool": "TaskPool", "engine": "Engine",
}

var qualified = regexp.MustCompile(`\b([A-Za-z]\w*)\.([A-Z]\w*)\b`)

// Every fib name the skill's text uses exists: a renamed or removed API
// fails here rather than in the code an agent writes from it.
func TestNamesExist(t *testing.T) {
	a := loadAPI(t)
	err := fs.WalkDir(FS(), ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(p, ".md") {
			return err
		}
		b, _ := fs.ReadFile(FS(), p)
		for i, line := range strings.Split(string(b), "\n") {
			for _, m := range qualified.FindAllStringSubmatch(line, -1) {
				x, name := m[1], m[2]
				if names, ok := a.pkgs[x]; ok {
					if !names[name] {
						t.Errorf("%s:%d: %s.%s does not exist", p, i+1, x, name)
					}
					continue
				}
				typ, ok := receivers[x]
				if !ok {
					if x[0] < 'A' || x[0] > 'Z' {
						continue // a local variable of a type the text does not name
					}
					typ = x
				}
				if known, ok := a.hasMember(typ, name); known && !ok {
					t.Errorf("%s:%d: %s.%s: %s has no %s", p, i+1, x, name, typ, name)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// The test above would pass on an empty index; make sure it is not one.
func TestAPIIndex(t *testing.T) {
	a := loadAPI(t)
	for _, c := range [][2]string{{"Context", "OnBody"}, {"BodyWriter", "OnDrain"}, {"Engine", "Run"}, {"TaskPool", "TryGo"}} {
		if known, ok := a.hasMember(c[0], c[1]); !known || !ok {
			t.Errorf("%s.%s not found in the index", c[0], c[1])
		}
	}
	if !a.pkgs["fibhttp"]["NewBodyWriter"] || !a.pkgs["fib"]["ErrPoolBusy"] {
		t.Error("package-level names missing from the index")
	}
	if _, err := os.Stat(filepath.Join("..", "http")); err != nil {
		t.Fatal(err)
	}
}
