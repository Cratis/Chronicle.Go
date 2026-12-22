// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package reactorstorage checks directly declared reactor storage dependencies.
package reactorstorage

import (
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"

	"github.com/cratis/chronicle.go/tools/internal/chroniclegen"
	facts "github.com/cratis/chronicle.go/tools/internal/projectionfacts"
	"golang.org/x/tools/go/analysis"
)

const (
	sdk      = "github.com/cratis/chronicle.go"
	reactors = sdk + "/reactors"
	code     = "CHR0032"
	message  = code + ": reactor depends directly on a MongoDB collection; use an application-owned abstraction"
)

// Analyzer advises against direct reactor storage dependencies.
var Analyzer = &analysis.Analyzer{
	Name: "chroniclereactorstorage",
	Doc:  "check explicitly declared reactor constructors and handlers for MongoDB collection dependencies",
	Run:  run,
}

type reporter struct {
	pass *analysis.Pass
	seen map[token.Pos]bool
	ends map[token.Pos]token.Pos
}

func run(pass *analysis.Pass) (any, error) {
	r := reporter{pass: pass, seen: map[token.Pos]bool{}, ends: fieldEnds(pass.Files)}
	for _, file := range pass.Files {
		if !chroniclegen.IsRegistrationOutput(pass.Fset, file) {
			r.inspect(file)
		}
	}
	for _, factory := range chroniclegen.ReadVetMetadata(pass.Pkg, pass.TypesInfo, pass.Fset, pass.Files).ReactorFactories {
		r.checkParams(factory.Signature(), 0)
	}
	return nil, nil
}

func fieldEnds(files []*ast.File) map[token.Pos]token.Pos {
	ends := make(map[token.Pos]token.Pos)
	for _, file := range files {
		for node := range ast.Preorder(file) {
			if field, ok := node.(*ast.Field); ok {
				indexFieldEnds(ends, field)
			}
		}
	}
	return ends
}

func indexFieldEnds(ends map[token.Pos]token.Pos, field *ast.Field) {
	for _, name := range field.Names {
		ends[name.Pos()] = field.Type.End()
	}
	ends[field.Type.Pos()] = field.Type.End()
}

func (r reporter) inspect(file *ast.File) {
	for node := range ast.Preorder(file) {
		if call, ok := node.(*ast.CallExpr); ok {
			r.checkRegistration(call)
		}
	}
}

func (r reporter) checkRegistration(call *ast.CallExpr) {
	info := r.pass.TypesInfo
	var index int
	switch {
	case facts.DirectFunction(info, call, sdk) == "RegisterReactor":
		index = 1
	case facts.DirectFunction(info, call, reactors) == "Define":
	default:
		return
	}
	if index >= len(call.Args) {
		return // One multi-value call can supply every argument.
	}
	receiver := registeredType(info, call.Fun)
	if receiver == nil {
		return
	}
	if factory := localFactory(info, call.Args[index], r.pass.Pkg); factory != nil && validFactoryResult(factory, receiver) {
		r.checkParams(factory, 0)
	}
	methods := types.NewMethodSet(receiver)
	for _, option := range call.Args[index+1:] {
		for _, name := range selectedMethods(info, option) {
			r.checkMethod(methods.Lookup(r.pass.Pkg, name))
		}
	}
}

func (r reporter) checkMethod(method *types.Selection) {
	if method == nil || method.Obj().Pkg() != r.pass.Pkg {
		return
	}
	sig := method.Obj().(*types.Func).Signature()
	start := 1 // The first parameter after optional context is the event.
	if sig.Params().Len() != 0 && types.TypeString(sig.Params().At(0).Type(), (*types.Package).Path) == "context.Context" {
		start++
	}
	r.checkParams(sig, start)
}

func validFactoryResult(sig *types.Signature, receiver types.Type) bool {
	results := sig.Results()
	return results.Len() >= 1 && results.Len() <= 2 && types.Identical(results.At(0).Type(), receiver) &&
		(results.Len() == 1 || types.Identical(results.At(1).Type(), types.Universe.Lookup("error").Type()))
}

func registeredType(info *types.Info, expr ast.Expr) types.Type {
	if index, ok := ast.Unparen(expr).(*ast.IndexExpr); ok {
		return info.TypeOf(index.Index)
	}
	return nil
}

func localFactory(info *types.Info, expr ast.Expr, pkg *types.Package) *types.Signature {
	switch expr := ast.Unparen(expr).(type) {
	case *ast.FuncLit:
		sig, _ := info.TypeOf(expr).(*types.Signature)
		return sig
	case *ast.Ident:
		fn, ok := info.Uses[expr].(*types.Func)
		if !ok || fn.Pkg() != pkg {
			return nil
		}
		if sig := fn.Signature(); sig.TypeParams().Len() == 0 {
			return sig
		}
	}
	return nil
}

func selectedMethods(info *types.Info, expr ast.Expr) []string {
	call, _ := ast.Unparen(expr).(*ast.CallExpr)
	name := facts.DirectFunction(info, call, reactors)
	if name != "Replay" && name != "OnceOnly" {
		return nil
	}
	var names []string
	for _, argument := range call.Args {
		if c := info.Types[argument].Value; c != nil && ast.IsExported(constant.StringVal(c)) {
			names = append(names, constant.StringVal(c))
		}
	}
	return names
}

func (r reporter) checkParams(sig *types.Signature, start int) {
	if sig.Variadic() {
		return
	}
	for i := start; i < sig.Params().Len(); i++ {
		param := sig.Params().At(i)
		if mongoCollection(param.Type()) {
			r.report(param.Pos())
		}
	}
}

func (r reporter) report(pos token.Pos) {
	end, local := r.ends[pos]
	if !local || r.seen[pos] {
		return
	}
	r.seen[pos] = true
	r.pass.Report(analysis.Diagnostic{Pos: pos, End: end, Category: code, URL: "#" + code, Message: message})
}

func mongoCollection(t types.Type) bool {
	ptr, ok := types.Unalias(t).(*types.Pointer)
	if !ok {
		return false
	}
	collection, ok := types.Unalias(ptr.Elem()).(*types.Named)
	if !ok || collection.Obj().Name() != "Collection" {
		return false
	}
	pkg := collection.Obj().Pkg()
	if pkg == nil {
		return false
	}
	switch pkg.Path() {
	case "go.mongodb.org/mongo-driver/mongo", "go.mongodb.org/mongo-driver/v2/mongo":
		return true
	default:
		return false
	}
}
