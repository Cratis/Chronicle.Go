// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package concurrencyscope checks event source concurrency literals.
package concurrencyscope

import (
	"go/ast"
	"go/constant"
	"go/types"

	"golang.org/x/tools/go/analysis"
)

const (
	code        = "CHR0062"
	message     = code + ": review the shared concurrency boundary; include EventSourceID for per-source concurrency"
	packagePath = "github.com/cratis/chronicle.go/eventsources"
)

// Analyzer advises when a nonzero concurrency selection omits the source ID.
var Analyzer = &analysis.Analyzer{
	Name: "chronicleconcurrencyscope",
	Doc:  "check constant event source and stream concurrency dimensions",
	Run:  run,
}

func run(pass *analysis.Pass) (any, error) {
	for _, file := range pass.Files {
		for node := range ast.Preorder(file) {
			literal, ok := node.(*ast.CompositeLit)
			if !ok {
				continue
			}
			if value := missingDimension(pass.TypesInfo, literal); value != nil {
				pass.Report(analysis.Diagnostic{Pos: value.Pos(), End: value.End(), Category: code, URL: "#" + code, Message: message})
			}
		}
	}
	return nil, nil
}

func missingDimension(info *types.Info, literal *ast.CompositeLit) ast.Expr {
	named := sourceLiteralType(info.TypeOf(literal))
	if named == nil {
		return nil
	}
	value := concurrencyField(literal, named.Underlying().(*types.Struct))
	if value == nil || !crossSource(info.Types[value].Value, named.Obj().Pkg()) {
		return nil
	}
	return value
}

func sourceLiteralType(t types.Type) *types.Named {
	named, ok := types.Unalias(t).(*types.Named)
	if !ok {
		return nil
	}
	if pkg := named.Obj().Pkg(); pkg == nil || pkg.Path() != packagePath {
		return nil
	}
	switch named.Obj().Name() {
	case "Definition", "Stream":
		return named
	default:
		return nil
	}
}

func crossSource(value constant.Value, pkg *types.Package) bool {
	if value == nil {
		return false
	}
	bits, known := constant.Uint64Val(value)
	if !known || bits == 0 {
		return false
	}
	source := dimension(pkg, "EventSourceID")
	valid := source | dimension(pkg, "EventSourceType") | dimension(pkg, "EventStreamID") | dimension(pkg, "EventStreamType")
	// Unrecognized bits are rejected by registration, not a shared boundary.
	return source != 0 && bits&^valid == 0 && bits&source == 0
}

func concurrencyField(literal *ast.CompositeLit, shape *types.Struct) ast.Expr {
	for i, element := range literal.Elts {
		if entry, ok := element.(*ast.KeyValueExpr); ok {
			if key, ok := entry.Key.(*ast.Ident); ok && key.Name == "Concurrency" {
				return entry.Value
			}
		} else if shape.Field(i).Name() == "Concurrency" {
			return element
		}
	}
	return nil
}

func dimension(pkg *types.Package, name string) uint64 {
	value, ok := pkg.Scope().Lookup(name).(*types.Const)
	if !ok {
		return 0
	}
	bits, _ := constant.Uint64Val(value.Val())
	return bits
}
