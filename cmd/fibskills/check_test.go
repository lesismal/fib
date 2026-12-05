package main

import (
	"bufio"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// The checker reports what testdata/bad marks with "// want rule ...", on
// those lines, and nothing else.
func TestCheckFindsWhatIsMarked(t *testing.T) {
	file := filepath.Join("testdata", "bad", "bad.go")
	findings, err := checkPaths([]string{file}, false)
	if err != nil {
		t.Fatal(err)
	}
	got := map[int][]string{}
	for _, f := range findings {
		got[f.pos.Line] = append(got[f.pos.Line], f.rule)
	}
	want := map[int][]string{}
	fh, err := os.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer fh.Close()
	s := bufio.NewScanner(fh)
	for line := 1; s.Scan(); line++ {
		if _, rules, ok := strings.Cut(s.Text(), "// want "); ok {
			want[line] = strings.Fields(rules)
		}
	}
	for line := range mergeKeys(got, want) {
		g, w := sorted(got[line]), sorted(want[line])
		if strings.Join(g, " ") != strings.Join(w, " ") {
			t.Errorf("bad.go:%d: reported %v, want %v", line, g, w)
		}
	}
}

func mergeKeys(a, b map[int][]string) map[int]bool {
	m := map[int]bool{}
	for k := range a {
		m[k] = true
	}
	for k := range b {
		m[k] = true
	}
	return m
}

func sorted(s []string) []string {
	s = append([]string(nil), s...)
	sort.Strings(s)
	return s
}

// The recipes the skill tells agents to copy pass the checker that the skill
// tells them to run.
func TestRecipesPassCheck(t *testing.T) {
	findings, err := checkPaths([]string{filepath.Join("..", "..", "skills", "...")}, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range findings {
		t.Error(f)
	}
}

// ./... skips testdata, and check exits 1 on findings and 0 without.
func TestCheckCommand(t *testing.T) {
	var out, errOut strings.Builder
	if code := run([]string{"check", "./..."}, &out, &errOut); code != 0 {
		t.Fatalf("check ./... in cmd/fibskills: exit %d\n%s%s", code, out.String(), errOut.String())
	}
	out.Reset()
	if code := run([]string{"check", "testdata/bad"}, &out, &errOut); code != 1 || !strings.Contains(out.String(), "[sleep]") {
		t.Fatalf("check testdata/bad: exit %d\n%s", code, out.String())
	}
	if code := run([]string{"check", "no-such-dir"}, &out, &errOut); code != 2 {
		t.Fatalf("check of a missing path: exit %d", code)
	}
}
