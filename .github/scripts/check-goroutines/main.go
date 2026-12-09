// Command check-goroutines lists every go statement in the Go files under
// a folder, tests left out, whose comment right above does not say
// "uncaught: <reason>". check-goroutines.sh runs it. It reads the code
// with Go's own parser, so a go statement anywhere on a line counts.
package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

var marker = regexp.MustCompile(`^uncaught: \S`)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: check-goroutines <folder>")
		os.Exit(2)
	}
	found := 0
	err := filepath.WalkDir(os.Args[1], func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		// Go itself skips folders whose name starts with _ or ., such as
		// the checkout of contrib's releases repository in _upstream.
		if d.IsDir() && path != os.Args[1] && (strings.HasPrefix(d.Name(), "_") || strings.HasPrefix(d.Name(), ".")) {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		files := token.NewFileSet()
		file, err := parser.ParseFile(files, path, nil, parser.ParseComments)
		if err != nil {
			return err
		}
		// The line each comment group ends on, and whether it holds the marker.
		marked := map[int]bool{}
		for _, group := range file.Comments {
			ok := false
			for _, c := range group.List {
				if marker.MatchString(strings.TrimSpace(strings.TrimPrefix(c.Text, "//"))) {
					ok = true
				}
			}
			marked[files.Position(group.End()).Line] = ok
		}
		ast.Inspect(file, func(n ast.Node) bool {
			if g, ok := n.(*ast.GoStmt); ok {
				at := files.Position(g.Pos())
				if !marked[at.Line-1] {
					fmt.Printf("%s:%d: go statement with no catcher\n", path, at.Line)
					found++
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if found > 0 {
		os.Exit(1)
	}
}
