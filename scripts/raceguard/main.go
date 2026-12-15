// Build a go test -overlay that counts goroutine launches in server and
// test code, including helpers and callbacks in other packages. The Go
// runtime, testing.T.Run and database/sql have workers of their own.
package main

import (
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

const guard = "github.com/NotTennaPod/NotTennaPod-Server/scripts/raceguard/guard"

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	out := os.Args[1]
	var listed map[string][]string
	check(json.NewDecoder(os.Stdin).Decode(&listed))
	replace := make(map[string]string)
	for _, root := range []string{"cmd", "internal"} {
		check(filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") {
				return err
			}
			src, err := os.ReadFile(path)
			check(err)
			code := instrument(path, src, listed[filepath.Dir(path)])
			if code != nil {
				dst := filepath.Join(out, path)
				check(os.MkdirAll(filepath.Dir(dst), 0755))
				check(os.WriteFile(dst, code, 0644))
				replace[path] = dst
			}
			return nil
		}))
	}
	check(json.NewEncoder(os.Stdout).Encode(map[string]any{"Replace": replace}))
}

func instrument(path string, src []byte, listed []string) []byte {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, src, parser.SkipObjectResolution)
	check(err)
	// Insert at token offsets, leaving line numbers and directives intact.
	edits := map[int]string{}
	add := func(pos token.Pos, text string) {
		i := fset.PositionFor(pos, false).Offset
		edits[i] += text
	}
	mark := func(call *ast.CallExpr) {
		add(call.Fun.Pos(), "raceguard.Launch(")
		add(call.Fun.End(), ")")
	}
	ast.Inspect(file, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.GoStmt:
			add(x.Pos(), "raceguard.Start();")
		case *ast.CallExpr:
			if s, ok := x.Fun.(*ast.SelectorExpr); ok {
				switch s.Sel.Name {
				case "Go", "Parallel", "AfterFunc", "NewTLSServer":
					mark(x)
				case "NewServer":
					if id, ok := s.X.(*ast.Ident); ok && id.Name == "httptest" {
						mark(x)
					}
				}
			}
		case *ast.FuncDecl:
			name := x.Name.Name
			if x.Recv != nil || x.Body == nil || x.Type.Params.NumFields() != 1 ||
				!strings.HasPrefix(name, "Test") || name == "TestMain" ||
				!strings.HasSuffix(path, "_test.go") || slices.Contains(listed, name) {
				break
			}
			p := x.Type.Params.List[0]
			sig, ok := p.Type.(*ast.StarExpr)
			if !ok {
				break
			}
			if typ, ok := sig.X.(*ast.SelectorExpr); !ok || typ.Sel.Name != "T" {
				break
			}
			param := "raceGuardTest"
			if len(p.Names) == 0 {
				add(p.Pos(), param+" ")
			} else if p.Names[0].Name == "_" {
				add(p.Pos(), param)
				param += "_"
			} else {
				param = p.Names[0].Name
			}
			add(x.Body.Lbrace+1, "raceguard.Check("+param+");")
		}
		return true
	})
	if len(edits) == 0 {
		return nil
	}
	add(file.Name.End(), fmt.Sprintf("; import raceguard %q", guard))
	var buf []byte
	for i, b := range src {
		buf = append(buf, edits[i]...)
		buf = append(buf, b)
	}
	return buf
}
