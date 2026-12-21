// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package reducerfoldintent checks for a reducer's undiscoverable fold method.
package reducerfoldintent

import (
	"go/ast"
	"go/types"

	"github.com/cratis/chronicle.go/tools/internal/projectionfacts"
	"golang.org/x/tools/go/analysis"
)

const (
	code         = "CHR0065"
	reducersPath = "github.com/cratis/chronicle.go/reducers"
)

// Analyzer reports a directly declared reducer with only an unexported fold.
var Analyzer = &analysis.Analyzer{
	Name: "chroniclereducerfoldintent",
	Doc:  "check for reducers that cannot discover their only fold because it is unexported",
	Run:  run,
}

func run(pass *analysis.Pass) (any, error) {
	for _, file := range pass.Files {
		if !ast.IsGenerated(file) {
			checkFile(pass, file)
		}
	}
	return nil, nil
}

func checkFile(pass *analysis.Pass, file *ast.File) {
	for node := range ast.Preorder(file) {
		call, _ := node.(*ast.CallExpr)
		if projectionfacts.DirectFunction(pass.TypesInfo, call, reducersPath) == "Define" && hasHiddenFold(pass.TypesInfo, call) {
			pass.Report(analysis.Diagnostic{
				Pos: call.Pos(), End: call.End(), Category: code, URL: "#" + code,
				Message: code + ": unexported fold method will not be discovered; export it or register an explicit handler",
			})
		}
	}
}

func hasHiddenFold(info *types.Info, call *ast.CallExpr) bool {
	// Options may install handlers. A non-default constructor is outside this check.
	if len(call.Args) != 2 {
		return false
	}
	factory, _ := call.Args[1].(*ast.Ident)
	if info.Uses[factory] != types.Universe.Lookup("nil") {
		return false
	}
	receiver := receiverType(info, call.Fun)
	if receiver == nil {
		return false
	}
	base := receiver
	if pointer, ok := base.(*types.Pointer); ok {
		base = types.Unalias(pointer.Elem())
	}
	if !plainNamedStruct(base) {
		return false
	}
	model := projectionfacts.TypeArgument(info.TypeOf(call.Args[0]), 0)
	return model != nil && onlyHiddenFold(types.NewMethodSet(receiver), model)
}

func receiverType(info *types.Info, expr ast.Expr) types.Type {
	switch generic := expr.(type) {
	case *ast.IndexExpr:
		return types.Unalias(info.TypeOf(generic.Index))
	case *ast.IndexListExpr:
		return types.Unalias(info.TypeOf(generic.Indices[0]))
	}
	return nil
}

func onlyHiddenFold(methods *types.MethodSet, model types.Type) bool {
	found := false
	for selection := range methods.Methods() {
		method := selection.Obj()
		if method.Exported() {
			return false
		}
		if method.Name() == "fold" && len(selection.Index()) == 1 {
			found = isFold(method.Type().(*types.Signature), model)
		}
	}
	return found
}

func isFold(signature *types.Signature, model types.Type) bool {
	inputs := signature.Params()
	if signature.Variadic() || inputs.Len() != 2 {
		return false
	}
	state := types.NewPointer(model)
	return plainNamedStruct(types.Unalias(inputs.At(0).Type())) && types.Identical(inputs.At(1).Type(), state) &&
		returnsState(signature.Results(), state)
}

func returnsState(outputs *types.Tuple, state types.Type) bool {
	switch outputs.Len() {
	case 1:
		return types.Identical(outputs.At(0).Type(), state)
	case 2:
		return types.Identical(outputs.At(0).Type(), state) && types.Identical(outputs.At(1).Type(), types.Universe.Lookup("error").Type())
	}
	return false
}

func plainNamedStruct(typ types.Type) bool {
	named, ok := typ.(*types.Named)
	if !ok || named.TypeArgs().Len() != 0 {
		return false
	}
	_, ok = named.Underlying().(*types.Struct)
	return ok
}
