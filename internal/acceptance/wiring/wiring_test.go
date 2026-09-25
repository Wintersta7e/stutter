package wiring_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/Wintersta7e/stutter/internal/harness"
)

// harnessPath is the import path whose configuration the compose path must fill.
const harnessPath = "github.com/Wintersta7e/stutter/internal/harness"

// goAPIOnly are the fields the compose path neither writes nor reads, each with why that is decided
// rather than missed. A field here that gains a compose-path writer is stale and fails the test.
func goAPIOnly() map[string]string {
	const (
		listenerSet = "the compose path's listener set carries it for every start"
		byName      = "a compose target dials each dependency by its service name through Stutter's DNS, " +
			"never by an address handed to its start"
	)

	return map[string]string{
		"Config.Connect": "the driven model: a compose target pulls for itself, so the compose path sets " +
			"Start instead",
		"Config.Opaque":        listenerSet,
		"Config.PostgresDSN":   listenerSet,
		"Config.HTTPHost":      listenerSet,
		"Config.BindHost":      listenerSet,
		"Config.AdvertiseHost": listenerSet,
		"Addresses.Opaque":     byName,
		"Addresses.Postgres":   byName,
		"Addresses.NATS":       byName,
		"Addresses.HTTP":       byName,
		"Addresses.HTTPS":      byName,
		"Addresses.HTTPCACert": "a compose target is handed the check's CA as a bound file, never as bytes",
	}
}

// notComposePath are the trees and files whose writers do not count: the harness itself, the tests'
// own helpers and fixtures, and the reference path.
func notComposePath() []string {
	return []string{
		"internal/harness/",
		"internal/acceptance/",
		"internal/toyservice/",
		"internal/toy/",
		"internal/cli/reference.go",
	}
}

func TestEveryHarnessFieldIsWiredOrGoAPIOnly(t *testing.T) {
	t.Parallel()

	items := append(fieldsOf("Config", reflect.TypeFor[harness.Config]()),
		fieldsOf("Addresses", reflect.TypeFor[harness.Addresses]())...)
	if len(items) == 0 {
		t.Fatal("wiring items=0")
	}

	if slices.Contains(items, "Config.HTTPTLS") {
		t.Error("harness.Config still has HTTPTLS")
	}

	used := scan(t, moduleRoot(t))
	decided := goAPIOnly()
	wired, apiOnly, unwired := 0, 0, 0

	for _, item := range items {
		_, listed := decided[item]

		switch {
		case used[item] > 0 && listed:
			t.Errorf("%s is listed Go-API only but the compose path uses it %d times", item, used[item])
		case used[item] > 0:
			wired++
		case listed:
			apiOnly++
		default:
			unwired++

			t.Errorf("%s: no compose-path writer or reader, and no decision", item)
		}
	}

	for name := range decided {
		if !slices.Contains(items, name) {
			t.Errorf("the Go-API-only list names %s, which is no field", name)
		}
	}

	t.Logf("wiring items=%d wired=%d go-api-only=%d unwired=%d", len(items), wired, apiOnly, unwired)

	for _, name := range slices.Sorted(func(yield func(string) bool) {
		for name := range decided {
			if !yield(name) {
				return
			}
		}
	}) {
		t.Logf("go-api-only %s: %s", name, decided[name])
	}
}

// fieldsOf names every field of a struct type, prefixed by the type's name.
func fieldsOf(name string, typ reflect.Type) []string {
	out := make([]string, 0, typ.NumField())

	for field := range typ.Fields() {
		out = append(out, name+"."+field.Name)
	}

	return out
}

// moduleRoot is the directory holding go.mod, above the test's own.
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

// source is one parsed production file on the compose path, with the name it imports the harness by.
type source struct {
	file    *ast.File
	harness string
}

// scan counts, per field, the compose path's writers of harness.Config and readers of
// harness.Addresses in every production file under internal/ and cmd/.
func scan(t *testing.T, root string) map[string]int {
	t.Helper()

	var sources []source

	fset := token.NewFileSet()

	for _, top := range []string{"internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, top), func(path string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}

			rel := filepath.ToSlash(strings.TrimPrefix(path, root+string(filepath.Separator)))

			if slices.ContainsFunc(
				notComposePath(),
				func(prefix string) bool { return strings.HasPrefix(rel, prefix) },
			) {
				return nil
			}

			file, parseErr := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
			if parseErr != nil {
				return parseErr
			}

			if name := importName(file); name != "" {
				sources = append(sources, source{file: file, harness: name})
			}

			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	t.Logf("compose-path files importing the harness=%d", len(sources))

	returning := configFuncs(sources)
	used := map[string]int{}

	for _, s := range sources {
		countUses(s, returning, used)
	}

	return used
}

// importName is the name a file imports the harness by, or "" when it does not.
func importName(file *ast.File) string {
	for _, spec := range file.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		if err != nil || path != harnessPath {
			continue
		}

		if spec.Name != nil {
			return spec.Name.Name
		}

		return "harness"
	}

	return ""
}

// isType reports whether expr names the harness type name.
func isType(expr ast.Expr, pkg, name string) bool {
	sel, ok := expr.(*ast.SelectorExpr)
	if !ok {
		return false
	}

	x, ok := sel.X.(*ast.Ident)

	return ok && x.Name == pkg && sel.Sel.Name == name
}

// configFuncs are the functions and methods whose one result is a harness.Config: a variable
// assigned from a call to one holds a configuration.
func configFuncs(sources []source) map[string]bool {
	out := map[string]bool{}

	for _, s := range sources {
		for _, decl := range s.file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if ok && fn.Type.Results != nil && len(fn.Type.Results.List) == 1 &&
				isType(fn.Type.Results.List[0].Type, s.harness, "Config") {
				out[fn.Name.Name] = true
			}
		}
	}

	return out
}

// calledName is the name a call calls: a function's or a method's.
func calledName(expr ast.Expr) string {
	call, ok := expr.(*ast.CallExpr)
	if !ok {
		return ""
	}

	switch fun := call.Fun.(type) {
	case *ast.Ident:
		return fun.Name
	case *ast.SelectorExpr:
		return fun.Sel.Name
	default:
		return ""
	}
}

// countUses counts one file's writes of Config fields and reads of Addresses fields.
func countUses(s source, returning map[string]bool, used map[string]int) {
	ast.Inspect(s.file, func(node ast.Node) bool {
		if lit, ok := node.(*ast.CompositeLit); ok && isType(lit.Type, s.harness, "Config") {
			for _, elt := range lit.Elts {
				if kv, ok := elt.(*ast.KeyValueExpr); ok {
					if key, ok := kv.Key.(*ast.Ident); ok {
						used["Config."+key.Name]++
					}
				}
			}
		}

		return true
	})

	for _, decl := range s.file.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok {
			countInFunc(s, fn, returning, used)
		}
	}
}

// countInFunc counts one function's writes through a variable or parameter holding a Config, and
// reads through a parameter of type Addresses. Variables are told apart by name within the function.
func countInFunc(s source, fn *ast.FuncDecl, returning map[string]bool, used map[string]int) {
	configs, addresses := map[string]bool{}, map[string]bool{}

	holdsConfig := func(value ast.Expr) bool {
		lit, ok := value.(*ast.CompositeLit)

		return ok && isType(lit.Type, s.harness, "Config") || returning[calledName(value)]
	}

	ast.Inspect(fn, func(node ast.Node) bool {
		switch n := node.(type) {
		case *ast.FuncType:
			if n.Params != nil {
				for _, field := range n.Params.List {
					for _, name := range field.Names {
						configs[name.Name] = configs[name.Name] || isType(field.Type, s.harness, "Config")
						addresses[name.Name] = isType(field.Type, s.harness, "Addresses")
					}
				}
			}
		case *ast.ValueSpec:
			for i, name := range n.Names {
				if n.Type != nil && isType(n.Type, s.harness, "Config") ||
					i < len(n.Values) && holdsConfig(n.Values[i]) {
					configs[name.Name] = true
				}
			}
		case *ast.AssignStmt:
			for i, lhs := range n.Lhs {
				if id, ok := lhs.(*ast.Ident); ok && n.Tok == token.DEFINE && i < len(n.Rhs) && holdsConfig(n.Rhs[i]) {
					configs[id.Name] = true
				}

				if sel, ok := lhs.(*ast.SelectorExpr); ok {
					if x, ok := sel.X.(*ast.Ident); ok && configs[x.Name] {
						used["Config."+sel.Sel.Name]++
					}
				}
			}
		case *ast.SelectorExpr:
			if x, ok := n.X.(*ast.Ident); ok && addresses[x.Name] {
				used["Addresses."+n.Sel.Name]++
			}
		default:
		}

		return true
	})
}
