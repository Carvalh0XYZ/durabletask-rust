// Extract facts from durabletask-go without compiling or executing its samples.
// Adapted from Microsoft durabletask-go tests/samples (Apache-2.0, licenses/go.txt).
package main

import (
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// Preserve duplicates. Fail closed if the pinned literal changes shape.
func names(path string) ([]string, error) {
	file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
	if err != nil {
		return nil, err
	}
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.VAR {
			continue
		}
		for _, spec := range gen.Specs {
			v := spec.(*ast.ValueSpec)
			if len(v.Names) != 1 || v.Names[0].Name != "catalogue" || len(v.Values) != 1 {
				continue
			}
			list, ok := v.Values[0].(*ast.CompositeLit)
			if !ok {
				return nil, fmt.Errorf("expected catalogue literal in %s", path)
			}
			var result []string
			for i, expr := range list.Elts {
				entry, ok := expr.(*ast.CompositeLit)
				if !ok {
					return nil, fmt.Errorf("expected sample literal at %d", i)
				}
				for _, field := range entry.Elts {
					pair, ok := field.(*ast.KeyValueExpr)
					if !ok {
						continue
					}
					key, ok := pair.Key.(*ast.Ident)
					if !ok || key.Name != "name" {
						continue
					}
					value, ok := pair.Value.(*ast.BasicLit)
					if !ok || value.Kind != token.STRING {
						return nil, fmt.Errorf("expected sample name literal at %d", i)
					}
					name, err := strconv.Unquote(value.Value)
					if err != nil {
						return nil, err
					}
					result = append(result, name)
				}
				if len(result) != i+1 {
					return nil, fmt.Errorf("expected one sample name at %d", i)
				}
			}
			return result, nil
		}
	}
	return nil, fmt.Errorf("missing catalogue in %s", path)
}

func main() {
	if len(os.Args) != 2 {
		log.Fatal("usage: scan <durabletask-go root>")
	}
	root := os.Args[1]
	listed, err := names(filepath.Join(root, "tests", "samples", "samples_test.go"))
	if err != nil {
		log.Fatal(err)
	}
	samples := filepath.Join(root, "samples")
	dirs, err := os.ReadDir(samples)
	if err != nil {
		log.Fatal(err)
	}
	packages := make(map[string][]string)
	for _, dir := range dirs {
		name := dir.Name()
		if !dir.IsDir() || name == "internal" || name == "testdata" {
			continue
		}
		path := filepath.Join(samples, name)
		files, err := os.ReadDir(path)
		if err != nil {
			log.Fatal(err)
		}
		for _, file := range files {
			if !strings.HasSuffix(file.Name(), ".go") || strings.HasSuffix(file.Name(), "_test.go") {
				continue
			}
			f, err := parser.ParseFile(token.NewFileSet(), filepath.Join(path, file.Name()), nil, parser.PackageClauseOnly)
			if err != nil {
				log.Fatal(err)
			}
			packages[name] = append(packages[name], f.Name.Name)
		}
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{"listed": listed, "packages": packages}); err != nil {
		log.Fatal(err)
	}
}
