package views_test

// Source integrity of the read model's tests: the oracle stays frozen and
// independent of the code it checks, and nothing a server runs reaches the
// oracle, the test harness or the storage seams for tests.

import (
	"crypto/sha256"
	"encoding/hex"
	"go/ast"
	"go/parser"
	"go/scanner"
	"go/token"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const module = "github.com/NotTennaPod/NotTennaPod-Server"

// The oracle's files, by the fingerprint of their code (codeFingerprint):
// library.go, filter.go, screens.go and encode.go are views' at 9ee1e1d
// with only the package name and the reads changed; queries.go holds its own
// copies of the four SQL reads (the json_remove literal included); export.go
// its accessors for the tests; api.go the read API's composition of
// responses at 9ee1e1d (api/read.go); surprise.go a naive implementation of
// Surprise's specification; statistics.go the statistics screen's rules,
// moved unchanged from internal/stats, and statistics_test.go
// their test, frozen with them.
var referenceHashes = map[string]string{
	"api.go":             "b893fa17c92d9133e607ba654517c249bda184c47b191c77580df452fb682d13",
	"surprise.go":        "ee9844d009bc74fa37f1dcb4711c175095bdeb4e355bfd38a1f3548e58d5defc",
	"encode.go":          "a202f0d2fe521cc529666b5d7593a75f8dd7656f866998f85f720d6fe3996bab",
	"export.go":          "a119c17099d4193b8da3d083ad776102719414c42764af5b157e62959fe9fa90",
	"filter.go":          "6478078804cb5d259e4193b3fc0f3bf41f531cf8450c4b3486f234f8c48343a0",
	"library.go":         "2557747eed6b40c2b45072ac37c2ef2b2070bb46000d04fd4420ee6d3176c292",
	"queries.go":         "0dd25a7e40259e2144a6f2c5b81d6b9830e1283014cdbdbf6d153cffa41695fe",
	"screens.go":         "62413985d90785d7a68a6674e76906a41bb3eaba41e017d759e93aeecec3d2f2",
	"statistics.go":      "cbefefd8575d2a9c1896660b2468714789f638310992565bd4d83a7bac72ae1c",
	"statistics_test.go": "7c70d177f7cc31d80389832d94a8001a7eaccbd73eae72ca8417181ab35feb4c",
}

// The storage names the oracle may use: row types, and the raw read.
var referenceStorageNames = []string{"CatalogRow", "EpisodeRow", "ErrNoAccount", "Head", "RawReadForTesting", "ReadTx", "RecordRow"}

// The module's packages the oracle may import, with the names it may use
// (nil: any): the contract's vector-bound primitives, storage's row types
// and raw read, and the statistics units and row (stats.Parts is shared
// with the read model; TestScreensMatchAndroid checks it against Android).
var referenceImports = map[string][]string{
	"internal/contract": nil,
	"internal/storage":  referenceStorageNames,
	"internal/stats":    {"Forever", "Part", "Parts", "Podcast"},
}

func moduleRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("no go.mod above the test")
		}
		dir = parent
	}
}

// codeFingerprint is the SHA-256 of a Go file's tokens without its comments
// and layout: each token's kind, and the text of identifiers and literals.
// Rewording a comment or reformatting keeps it; any change to the code
// changes it.
func codeFingerprint(t *testing.T, name string, src []byte) string {
	t.Helper()
	fset := token.NewFileSet()
	var s scanner.Scanner
	s.Init(fset.AddFile(name, -1, len(src)), src, func(pos token.Position, msg string) {
		t.Fatalf("reference/%s: %s: %s", name, pos, msg)
	}, 0)
	h := sha256.New()
	for {
		_, tok, lit := s.Scan()
		if tok == token.EOF {
			break
		}
		h.Write([]byte(tok.String()))
		if tok.IsLiteral() { // identifiers and basic literals
			h.Write([]byte{0})
			h.Write([]byte(lit))
		}
		h.Write([]byte{'\n'})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// directives are a file's build constraints and compiler directives
// (//go:build, // +build, //go:..., //line): comments to the fingerprint, but
// they change what the Go tool compiles, so the oracle has none.
func directives(f *ast.File) []string {
	var found []string
	for _, group := range f.Comments {
		for _, c := range group.List {
			text := c.Text
			if strings.HasPrefix(text, "//go:") || strings.HasPrefix(text, "//line ") || strings.HasPrefix(text, "/*line ") ||
				strings.HasPrefix(strings.TrimSpace(strings.TrimPrefix(text, "//")), "+build") {
				found = append(found, text)
			}
		}
	}
	return found
}

// TestReferenceIsFrozen: the oracle's code is exactly the pinned code
// (its comments may be reworded, and it has no build constraint or compiler
// directive, which a comment-free fingerprint would not see); of the module
// it imports only what referenceImports lists, so neither the read model nor
// its harness, and it reads records with its own copy of the list views'
// projection.
func TestReferenceIsFrozen(t *testing.T) {
	dir := filepath.Join(moduleRoot(t), "internal", "views", "reference")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	fset := token.NewFileSet()
	for _, e := range entries {
		names = append(names, e.Name())
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if got := codeFingerprint(t, e.Name(), b); got != referenceHashes[e.Name()] {
			t.Errorf("reference/%s changed (code fingerprint %s): the oracle is frozen", e.Name(), got)
		}
		f, err := parser.ParseFile(fset, e.Name(), b, parser.ParseComments)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range directives(f) {
			t.Errorf("reference/%s has the directive %q: the oracle is frozen as it compiles", e.Name(), d)
		}
		allowed := map[string][]string{} // by the name the file imports a package as
		for _, imp := range f.Imports {
			p, _ := strconv.Unquote(imp.Path.Value)
			rel, ok := strings.CutPrefix(p, module+"/")
			if !ok {
				continue
			}
			names, ok := referenceImports[rel]
			name := path.Base(p)
			if imp.Name != nil {
				name = imp.Name.Name
			}
			if !ok || name == "." || name == "_" {
				t.Errorf("reference/%s imports %s as %s", e.Name(), p, name)
				continue
			}
			allowed[name] = names
		}
		ast.Inspect(f, func(n ast.Node) bool {
			if sel, ok := n.(*ast.SelectorExpr); ok {
				if id, ok := sel.X.(*ast.Ident); ok {
					if names, ok := allowed[id.Name]; ok && names != nil && !slices.Contains(names, sel.Sel.Name) {
						t.Errorf("reference/%s uses %s.%s", e.Name(), id.Name, sel.Sel.Name)
					}
				}
			}
			return true
		})
	}
	if len(names) != len(referenceHashes) {
		t.Errorf("the oracle's files are %v", names)
	}
	q, _ := os.ReadFile(filepath.Join(dir, "queries.go"))
	if !strings.Contains(string(q), `json_remove(value, '$.description', '$.chapters')`) {
		t.Error("the oracle's queries lost their own copy of the projection")
	}
}

// TestFrozenCheckSeesCodeNotComments: what the frozen check ignores and what
// it catches, on small sources: a reworded comment and a semicolon written out
// keep the fingerprint; a moved statement boundary changes it; a build
// constraint or compiler directive is found.
func TestFrozenCheckSeesCodeNotComments(t *testing.T) {
	const base = "package p\n\n// F returns x.\nfunc F(x int) int {\n\ty := x\n\treturn y\n}\n"
	fp := func(src string) string { return codeFingerprint(t, "p.go", []byte(src)) }
	same := map[string]string{
		"reworded comment":   strings.Replace(base, "// F returns x.", "// F gives back its argument.", 1),
		"explicit semicolon": strings.Replace(base, "\ty := x\n\treturn y", "\ty := x; return y", 1),
	}
	for name, src := range same {
		if fp(src) != fp(base) {
			t.Errorf("%s changed the fingerprint", name)
		}
	}
	if fp(base) == fp(strings.Replace(base, "\treturn y", "\treturn\n\ty", 1)) {
		t.Error("a statement boundary after return kept the fingerprint")
	}
	for _, directive := range []string{"//go:build ignore\n\n", "// +build ignore\n\n", "//go:generate echo\n", "//line other.go:1\n"} {
		f, err := parser.ParseFile(token.NewFileSet(), "p.go", directive+base, parser.ParseComments)
		if err != nil {
			t.Fatal(err)
		}
		if got := directives(f); len(got) != 1 {
			t.Errorf("%q: directives found %q", directive, got)
		}
	}
	f, err := parser.ParseFile(token.NewFileSet(), "p.go", base, parser.ParseComments)
	if err != nil {
		t.Fatal(err)
	}
	if got := directives(f); len(got) != 0 {
		t.Errorf("an ordinary comment was taken for a directive: %q", got)
	}
}

type goPackage struct {
	imports []string
	calls   map[string][]string // *ForTesting names → where
}

// productionPackages parses every non-test Go file of the module.
func productionPackages(t *testing.T, root string) map[string]*goPackage {
	t.Helper()
	pkgs := map[string]*goPackage{}
	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if name := d.Name(); path != root && (strings.HasPrefix(name, ".") || name == "testdata" || name == "node_modules") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		rel, _ := filepath.Rel(root, filepath.Dir(path))
		ip := module
		if rel != "." {
			ip += "/" + filepath.ToSlash(rel)
		}
		f, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		p := pkgs[ip]
		if p == nil {
			p = &goPackage{calls: map[string][]string{}}
			pkgs[ip] = p
		}
		for _, imp := range f.Imports {
			s, _ := strconv.Unquote(imp.Path.Value)
			if strings.HasPrefix(s, module) {
				p.imports = append(p.imports, s)
			}
		}
		ast.Inspect(f, func(n ast.Node) bool {
			var name string
			switch x := n.(type) {
			case *ast.SelectorExpr:
				name = x.Sel.Name
			case *ast.CallExpr:
				if id, ok := x.Fun.(*ast.Ident); ok {
					name = id.Name
				}
			}
			if strings.HasSuffix(name, "ForTesting") {
				p.calls[name] = append(p.calls[name], fset.Position(n.Pos()).String())
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return pkgs
}

// TestTestSeamsStayInTests: the programs (cmd/...) reach neither the oracle
// nor the harness, and outside them only storage itself uses its seams for
// tests.
func TestTestSeamsStayInTests(t *testing.T) {
	root := moduleRoot(t)
	pkgs := productionPackages(t, root)
	harness := []string{module + "/internal/views/reference", module + "/internal/views/viewstest"}
	reached := map[string]bool{}
	var walk func(string)
	walk = func(p string) {
		if reached[p] {
			return
		}
		reached[p] = true
		if pkg := pkgs[p]; pkg != nil {
			for _, q := range pkg.imports {
				walk(q)
			}
		}
	}
	programs := 0
	for p := range pkgs {
		if strings.HasPrefix(p, module+"/cmd/") {
			programs++
			walk(p)
		}
	}
	if programs == 0 || !reached[module+"/internal/views"] || !reached[module+"/internal/storage"] {
		t.Fatalf("the programs' import graph looks wrong: %d programs, %d packages", programs, len(reached))
	}
	for _, h := range harness {
		if reached[h] {
			t.Errorf("a program reaches %s", h)
		}
	}
	for p, pkg := range pkgs {
		if p == module+"/internal/storage" || slices.Contains(harness, p) {
			continue
		}
		for name, where := range pkg.calls {
			t.Errorf("%s uses %s outside the tests: %v", p, name, where)
		}
	}
}
