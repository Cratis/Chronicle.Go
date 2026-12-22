// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package keyredirectionpii checks for explicit PII writes to redirected keys.
package keyredirectionpii

import (
	"go/ast"
	"go/constant"
	"go/types"
	"strings"

	facts "github.com/cratis/chronicle.go/tools/internal/projectionfacts"
	"golang.org/x/tools/go/analysis"
)

const (
	code    = "CHR0043"
	message = code + ": this redirected projection writes event PII; keep the source key or omit the PII write"
)

// Analyzer advises about a provable PII write with a redirected key.
var Analyzer = &analysis.Analyzer{
	Name: "chroniclekeyredirectionpii",
	Doc:  "check direct fluent Chronicle mappings that copy PII to a redirected key",
	Run:  run,
}

func run(pass *analysis.Pass) (any, error) {
	for _, file := range pass.Files {
		index := facts.IndexFile(pass.TypesInfo, file)
		for node := range ast.Preorder(file) {
			if block, ok := node.(*ast.BlockStmt); ok {
				inspectBlock(pass, index, block)
			}
		}
	}
	return nil, nil
}

func inspectBlock(pass *analysis.Pass, index facts.Index, block *ast.BlockStmt) {
	for i := 1; i+1 < len(block.List); i++ {
		if key := redirectedWrite(index, block.List[i-1:i+2]); key != nil {
			pass.Report(analysis.Diagnostic{Pos: key.Pos(), End: key.End(), Category: code, URL: "#" + code, Message: message})
		}
	}
}

func redirectedWrite(index facts.Index, statements []ast.Stmt) *ast.CallExpr {
	builder, from, ok := singleFrom(index, statements)
	if !ok {
		return nil
	}
	eventType := index.HandleType(from.Args[1], facts.EventPackage)
	event := facts.FlatModelFields(eventType)
	model := facts.FlatFields(index.HandleType(builder.Args[1], facts.ModelPackage), isString, false)
	if !simpleEvent(event) || !copiesPII(index, from.Args[2], model, event) {
		return nil
	}
	return redirectedKey(index, from.Args[3], eventType, event)
}

func singleFrom(index facts.Index, statements []ast.Stmt) (*ast.CallExpr, *ast.CallExpr, bool) {
	id, builder := facts.Initializer(statements[0])
	if facts.DirectFunction(index.Info, builder, facts.ProjectionsPath) != "NewBuilder" || len(builder.Args) != 2 {
		return nil, nil, false
	}
	from := facts.ExpressionCall(statements[1])
	if facts.DirectFunction(index.Info, from, facts.ProjectionsPath) != "From" || len(from.Args) != 4 {
		return nil, nil, false
	}
	obj := index.Info.Defs[id]
	return builder, from, obj == index.Object(from.Args[0]) && index.OnlyBuildAnd(obj, 1) && returnsBuild(index, statements[2], obj)
}

func returnsBuild(index facts.Index, stmt ast.Stmt, builder types.Object) bool {
	ret, ok := stmt.(*ast.ReturnStmt)
	if !ok || len(ret.Results) != 1 {
		return false
	}
	call, ok := ret.Results[0].(*ast.CallExpr)
	if !ok {
		return false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	return ok && sel.Sel.Name == "Build" && index.Object(sel.X) == builder
}

func simpleEvent(fields []facts.Field) bool {
	if len(fields) == 0 {
		return false
	}
	for _, field := range fields {
		if !explicitString(field) || !plainEventTag(field.Chronicle) {
			return false
		}
	}
	return true
}

func explicitString(field facts.Field) bool { return field.Tagged && isString(field.Type) }

func plainEventTag(tag string) bool { return tag == "" || tag == "pii" }

func redirectedKey(index facts.Index, expr ast.Expr, eventType types.Type, event []facts.Field) *ast.CallExpr {
	call, _ := ast.Unparen(expr).(*ast.CallExpr)
	switch facts.DirectFunction(index.Info, call, facts.ProjectionsPath) {
	case "UsingKey":
		if _, known := index.PathField(call.Args[0], event); known && types.Identical(facts.TypeArgument(index.Info.TypeOf(call.Args[0]), 0), eventType) {
			return call
		}
	case "UsingConstantKey":
		if value := index.Info.Types[call.Args[0]].Value; value != nil && facts.SimpleName.MatchString(constant.StringVal(value)) {
			return call
		}
	}
	return nil
}

func copiesPII(index facts.Index, expr ast.Expr, model, event []facts.Field) bool {
	write := directMap(index, expr)
	if write == nil {
		return false
	}
	target, valid := index.PathField(write.Args[1], model)
	source, known := index.PathField(write.Args[2], event)
	return valid && target.Tagged && !strings.EqualFold(target.GoName, "id") && known && source.Chronicle == "pii"
}

func directMap(index facts.Index, expr ast.Expr) *ast.CallExpr {
	callback, ok := ast.Unparen(expr).(*ast.FuncLit)
	if !ok || len(callback.Body.List) != 1 {
		return nil
	}
	params := callback.Type.Params.List[0].Names
	write := facts.ExpressionCall(callback.Body.List[0])
	if len(params) != 1 || facts.DirectFunction(index.Info, write, facts.ProjectionsPath) != "Map" {
		return nil
	}
	if index.Object(write.Args[0]) != index.Info.Defs[params[0]] {
		return nil
	}
	return write
}

func isString(t types.Type) bool { return types.Identical(t, types.Typ[types.String]) }
