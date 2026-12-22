// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package reactoronceonly checks explicit reactors that return append effects.
package reactoronceonly

import (
	"go/ast"
	"go/types"

	"github.com/cratis/chronicle.go/tools/internal/projectionfacts"
	"golang.org/x/tools/go/analysis"
)

const (
	sdk      = "github.com/cratis/chronicle.go"
	reactors = sdk + "/reactors"
	code     = "CHR0022"
	message  = code + ": this handler returns append effects; use OnceOnly if replay must not append them again"
)

// Analyzer advises about replay of a provable event append result.
var Analyzer = &analysis.Analyzer{
	Name: "chroniclereactoronceonly",
	Doc:  "check append-returning callbacks registered without OnceOnly",
	Run:  run,
}

func run(pass *analysis.Pass) (any, error) {
	for _, file := range pass.Files {
		for node := range ast.Preorder(file) {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				continue
			}
			if effect := appendCallback(pass.TypesInfo, call); effect != nil {
				pass.Report(analysis.Diagnostic{Pos: effect.Pos(), End: effect.End(), Category: code, URL: "#" + code, Message: message})
			}
		}
	}
	return nil, nil
}

func appendCallback(info *types.Info, registration *ast.CallExpr) *ast.CallExpr {
	index := handlersArgument(info, registration)
	// One multi-value call can supply every argument, leaving no handler list to read.
	if index < 0 || index >= len(registration.Args) || !knownReplayPolicy(info, registration.Args[index+1:]) {
		return nil
	}
	handlers, ok := ast.Unparen(registration.Args[index]).(*ast.CompositeLit)
	if !ok || len(handlers.Elts) != 1 {
		return nil
	}
	// A second handler or unknown option can install a replay replacement.
	call, _ := ast.Unparen(handlers.Elts[0]).(*ast.CallExpr)
	if projectionfacts.DirectFunction(info, call, reactors) != "Returning" {
		return nil
	}
	sig, ok := types.Unalias(info.TypeOf(call.Args[0])).Underlying().(*types.Signature)
	if !ok || !appendResult(sig.Results().At(0).Type()) {
		return nil
	}
	return call
}

func handlersArgument(info *types.Info, call *ast.CallExpr) int {
	if projectionfacts.DirectFunction(info, call, reactors) == "DefineHandlers" {
		return 1
	}
	if projectionfacts.DirectFunction(info, call, sdk) == "RegisterReactorHandlers" {
		return 2
	}
	return -1
}

func knownReplayPolicy(info *types.Info, options []ast.Expr) bool {
	for _, expr := range options {
		option, _ := ast.Unparen(expr).(*ast.CallExpr)
		switch projectionfacts.DirectFunction(info, option, reactors) {
		case "WithID", "WithEventSequence", "WithSourceStore", "PerEvent", "StartAtTail":
		default:
			return false
		}
	}
	return true
}

func appendResult(t types.Type) bool {
	if typ := dereference(t); appends(typ, "Entry") || appends(typ, "EventsWithConcurrencyScopes") {
		return true
	}
	switch list := types.Unalias(t).Underlying().(type) {
	case *types.Slice:
		return appends(dereference(list.Elem()), "Entry")
	case *types.Array:
		return list.Len() > 0 && appends(dereference(list.Elem()), "Entry")
	default:
		return false
	}
}

func dereference(t types.Type) types.Type {
	if ptr, ok := types.Unalias(t).Underlying().(*types.Pointer); ok {
		return ptr.Elem()
	}
	return t
}

func appends(t types.Type, name string) bool {
	named, ok := types.Unalias(t).(*types.Named)
	return ok && named.Obj().Pkg() != nil && named.Obj().Pkg().Path() == sdk+"/eventsequences" && named.Obj().Name() == name
}
