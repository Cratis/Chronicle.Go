// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package redundantautomap checks projection roots that request the AutoMap they already have.
package redundantautomap

import (
	"go/ast"
	"go/types"

	"golang.org/x/tools/go/analysis"
)

const (
	projectionsPath = "github.com/cratis/chronicle.go/projections"
	code            = "CHR0028"
	message         = code + ": AutoMap is the default for a projection root; remove the redundant option"
)

// rootDeclarations take the root option list; AutoMap is their default.
// Children, nested and registered nodes inherit, so an explicit AutoMap can change them and is not checked.
var rootDeclarations = map[string]bool{"NewBuilder": true, "ModelBound": true, "ModelBoundDescriptor": true}

// Analyzer reports AutoMap options that cannot change a projection root.
var Analyzer = &analysis.Analyzer{
	Name: "chronicleredundantautomap",
	Doc:  "check Chronicle projection roots for a redundant AutoMap option",
	Run:  run,
}

type matcher struct {
	info *types.Info
	pkg  *types.PkgName
}

func run(pass *analysis.Pass) (any, error) {
	for _, file := range pass.Files {
		if pkg := canonicalImport(pass.TypesInfo, file); pkg != nil {
			matcher{info: pass.TypesInfo, pkg: pkg}.inspect(pass, file)
		}
	}
	return nil, nil
}

func canonicalImport(info *types.Info, file *ast.File) *types.PkgName {
	for _, spec := range file.Imports {
		if spec.Name != nil {
			continue
		}
		pkg, ok := info.Implicits[spec].(*types.PkgName)
		if ok && pkg.Imported().Path() == projectionsPath {
			return pkg
		}
	}
	return nil
}

func (m matcher) inspect(pass *analysis.Pass, file *ast.File) {
	for node := range ast.Preorder(file) {
		call, ok := node.(*ast.CallExpr)
		if !ok || call.Ellipsis.IsValid() || !rootDeclarations[m.functionName(call.Fun)] {
			continue
		}
		for _, selector := range m.redundantAutoMaps(call) {
			pass.Report(analysis.Diagnostic{Pos: selector.Pos(), End: selector.End(), Category: code, URL: "#" + code, Message: message})
		}
	}
}

// redundantAutoMaps returns the AutoMap selectors of a root call whose options are all direct projections
// option calls without NoAutoMap; any other option could switch AutoMap off, so the call is skipped.
func (m matcher) redundantAutoMaps(call *ast.CallExpr) []*ast.Ident {
	var found []*ast.Ident
	for _, arg := range optionArguments(m.functionName(call.Fun), call.Args) {
		option, ok := arg.(*ast.CallExpr)
		if !ok {
			return nil
		}
		switch m.functionName(option.Fun) {
		case "":
			return nil
		case "NoAutoMap":
			return nil
		case "AutoMap":
			found = append(found, option.Fun.(*ast.SelectorExpr).Sel)
		}
	}
	return found
}

func optionArguments(function string, args []ast.Expr) []ast.Expr {
	first := 1
	if function == "NewBuilder" {
		first = 2
	}
	if len(args) < first {
		return nil
	}
	return args[first:]
}

// functionName names a projections package function referenced directly through the canonical import,
// with or without explicit type arguments; otherwise it is empty.
func (m matcher) functionName(expr ast.Expr) string {
	switch generic := expr.(type) {
	case *ast.IndexExpr:
		expr = generic.X
	case *ast.IndexListExpr:
		expr = generic.X
	}
	selector, ok := expr.(*ast.SelectorExpr)
	if !ok {
		return ""
	}
	if id, ok := selector.X.(*ast.Ident); !ok || m.info.Uses[id] != m.pkg {
		return ""
	}
	obj, ok := m.info.Uses[selector.Sel].(*types.Func)
	if !ok || obj != m.pkg.Imported().Scope().Lookup(selector.Sel.Name) {
		return ""
	}
	return obj.Name()
}
