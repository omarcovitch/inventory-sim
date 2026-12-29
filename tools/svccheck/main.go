// Command svccheck checks the rules for code under services/ (see the
// README) and that the infrastructure is unchanged.
//
//	go run ./tools/svccheck
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

const module = "inventory"

var allowedStd = map[string]bool{
	"bytes": true, "cmp": true, "context": true, "crypto/sha256": true, "encoding/hex": true,
	"encoding/json": true, "errors": true, "fmt": true, "hash/fnv": true, "iter": true,
	"log/slog": true, "maps": true, "math": true, "slices": true, "sort": true, "strconv": true,
	"strings": true, "time": true, "unicode": true, "unicode/utf8": true,
}

var allowedInfra = map[string]bool{
	module + "/infra/rt": true, module + "/infra/store": true, module + "/infra/queue": true,
	module + "/infra/cloud": true, module + "/infra/agentapi": true, module + "/model": true,
}

var forbiddenTime = map[string]string{
	"Now": "rt.Now", "Sleep": "rt.Sleep", "Since": "rt.Now", "Until": "rt.Now",
	"After": "rt.Sleep", "Tick": "rt.Sleep", "NewTimer": "rt.Sleep", "NewTicker": "rt.Sleep", "AfterFunc": "rt.Go",
}

type finding struct {
	pos  token.Position
	msg  string
	warn bool
}

func main() {
	root := "."
	if len(os.Args) > 1 {
		root = os.Args[1]
	}
	var out []finding
	pkgs := map[string][]string{} // dir to go files
	_ = filepath.WalkDir(filepath.Join(root, "services"), func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(p, ".go") {
			pkgs[filepath.Dir(p)] = append(pkgs[filepath.Dir(p)], p)
		}
		return nil
	})
	var dirs []string
	for d := range pkgs {
		dirs = append(dirs, d)
	}
	sort.Strings(dirs)
	for _, dir := range dirs {
		out = append(out, checkPackage(root, dir, pkgs[dir])...)
	}
	out = append(out, checkProtected(root)...)
	errs := 0
	for _, f := range out {
		kind := "error"
		if f.warn {
			kind = "warning"
		} else {
			errs++
		}
		if f.pos.Filename != "" {
			fmt.Printf("%s:%d: %s: %s\n", f.pos.Filename, f.pos.Line, kind, f.msg)
		} else {
			fmt.Printf("%s: %s\n", kind, f.msg)
		}
	}
	if errs > 0 {
		os.Exit(1)
	}
	fmt.Println("svccheck: ok")
}

// serviceOf returns the service a services/ directory belongs to.
func serviceOf(root, dir string) string {
	rel, _ := filepath.Rel(filepath.Join(root, "services"), dir)
	return strings.Split(filepath.ToSlash(rel), "/")[0]
}

func checkPackage(root, dir string, files []string) []finding {
	var out []finding
	fset := token.NewFileSet()
	var parsed []*ast.File
	svc := serviceOf(root, dir)
	for _, f := range files {
		af, err := parser.ParseFile(fset, f, nil, parser.ParseComments)
		if err != nil {
			out = append(out, finding{msg: err.Error()})
			continue
		}
		parsed = append(parsed, af)
	}
	add := func(n ast.Node, warn bool, format string, a ...any) {
		out = append(out, finding{pos: fset.Position(n.Pos()), msg: fmt.Sprintf(format, a...), warn: warn})
	}
	for _, af := range parsed {
		isTest := strings.HasSuffix(fset.Position(af.Pos()).Filename, "_test.go")
		timeName := ""
		for _, im := range af.Imports {
			path, _ := strconv.Unquote(im.Path.Value)
			switch {
			case allowedStd[path], allowedInfra[path]:
			case path == module+"/services/"+svc || strings.HasPrefix(path, module+"/services/"+svc+"/"):
			case isTest && path == "testing":
			case strings.HasPrefix(path, module+"/services/"):
				add(im, false, "imports %s: a service must not import another service (they are separate processes)", path)
			default:
				add(im, false, "imports %s: not allowed in a service (see the README for what is)", path)
			}
			if path == "time" {
				timeName = "time"
				if im.Name != nil {
					timeName = im.Name.Name
				}
			}
		}
		for _, decl := range af.Decls {
			gd, ok := decl.(*ast.GenDecl)
			if !ok || gd.Tok != token.VAR {
				continue
			}
			for _, spec := range gd.Specs {
				vs := spec.(*ast.ValueSpec)
				if len(vs.Values) == 0 || !allErrors(vs.Values) {
					add(vs, false, "package-level variable %s: services keep no package-level state (replicas are separate processes); only errors.New/fmt.Errorf sentinels are allowed", vs.Names[0].Name)
				}
			}
		}
		ast.Inspect(af, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.GoStmt:
				add(x, false, "go statement: start goroutines with rt.Go or rt.Group.Go")
			case *ast.ChanType:
				add(x, false, "channel: services do not use channels (use rt.Group to wait, rt.Mutex to lock)")
			case *ast.SelectStmt:
				add(x, false, "select: services do not use channels")
			case *ast.SendStmt:
				add(x, false, "channel send: services do not use channels")
			case *ast.UnaryExpr:
				if x.Op == token.ARROW {
					add(x, false, "channel receive: services do not use channels")
				}
			case *ast.SelectorExpr:
				if id, ok := x.X.(*ast.Ident); ok && timeName != "" && id.Name == timeName {
					if alt, bad := forbiddenTime[x.Sel.Name]; bad {
						add(x, false, "time.%s: simulated time only; use %s", x.Sel.Name, alt)
					}
				}
			}
			return true
		})
	}
	// Type-check, to find ranges over maps.
	conf := types.Config{Importer: importer.ForCompiler(fset, "source", nil), Error: func(error) {}}
	info := &types.Info{Types: map[ast.Expr]types.TypeAndValue{}}
	_, _ = conf.Check(dir, fset, parsed, info)
	for _, af := range parsed {
		ast.Inspect(af, func(n ast.Node) bool {
			if rs, ok := n.(*ast.RangeStmt); ok {
				if tv, ok := info.Types[rs.X]; ok {
					if _, isMap := tv.Type.Underlying().(*types.Map); isMap {
						add(rs, true, "range over a map: its order changes from run to run, so the same seed may not reproduce a run; sort the keys if order matters")
					}
				}
			}
			return true
		})
	}
	return out
}

func allErrors(vals []ast.Expr) bool {
	for _, v := range vals {
		call, ok := v.(*ast.CallExpr)
		if !ok {
			return false
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return false
		}
		pkg, ok := sel.X.(*ast.Ident)
		if !ok || !((pkg.Name == "errors" && sel.Sel.Name == "New") || (pkg.Name == "fmt" && sel.Sel.Name == "Errorf")) {
			return false
		}
	}
	return true
}

// checkProtected reports changes to files grading replaces with its own.
func checkProtected(root string) []finding {
	var out []finding
	for _, p := range protectedFiles() {
		b, err := os.ReadFile(filepath.Join(root, p.path))
		if err != nil {
			out = append(out, finding{msg: fmt.Sprintf("%s is missing: grading uses the original", p.path)})
			continue
		}
		sum := sha256.Sum256(b)
		if hex.EncodeToString(sum[:]) != p.sum {
			out = append(out, finding{msg: fmt.Sprintf("%s was changed: grading uses the original, so the change has no effect there", p.path), warn: true})
		}
	}
	return out
}

type protected struct{ path, sum string }
