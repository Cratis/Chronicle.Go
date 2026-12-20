// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package projectionfacts

import (
	"go/ast"
	"go/types"
)

// RootCalls recognizes a fresh enabled builder, its contiguous declarations
// of the given kind, and a final Build. All builder uses must be accounted for.
func (m Index) RootCalls(statements []ast.Stmt, kind string) (types.Type, []*ast.CallExpr) {
	if len(statements) < 3 {
		return nil, nil
	}
	id, root := Initializer(statements[0])
	if id == nil || !m.AutoMapRoot(root) {
		return nil, nil
	}
	model := m.HandleType(root.Args[1], ModelPackage)
	if model == nil {
		return nil, nil
	}
	builder := m.Info.Defs[id]
	var calls []*ast.CallExpr
	for _, stmt := range statements[1:] {
		call := ExpressionCall(stmt)
		if DirectFunction(m.Info, call, ProjectionsPath) != kind || len(call.Args) == 0 || m.Object(call.Args[0]) != builder {
			if len(calls) > 0 && m.onlyFinalBuild(stmt, builder, len(calls)) {
				return model, calls
			}
			return nil, nil
		}
		calls = append(calls, call)
	}
	return nil, nil
}

func (m Index) onlyFinalBuild(stmt ast.Stmt, builder types.Object, callCount int) bool {
	var values []ast.Expr
	switch s := stmt.(type) {
	case *ast.AssignStmt:
		values = s.Rhs
	case *ast.ReturnStmt:
		values = s.Results
	}
	if len(values) != 1 || !m.OnlyBuildAnd(builder, callCount) {
		return false
	}
	call, ok := values[0].(*ast.CallExpr)
	if !ok || len(call.Args) != 0 {
		return false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	return ok && sel.Sel.Name == "Build" && m.Object(sel.X) == builder
}

// Callback recognizes a direct callback with one named parameter.
func (m Index) Callback(expr ast.Expr) (types.Object, []ast.Stmt) {
	body, ok := expr.(*ast.FuncLit)
	if !ok || len(body.Type.Params.List) != 1 || len(body.Type.Params.List[0].Names) != 1 {
		return nil, nil
	}
	return m.Info.Defs[body.Type.Params.List[0].Names[0]], body.Body.List
}

// CopyMapping resolves a From callback that is empty or a single, same-type
// Map or MapAs call. Other writes or indirect callbacks are not understood.
func (m Index) CopyMapping(expr ast.Expr, model, event []Field) (*ast.CallExpr, Field, bool) {
	if _, nilCallback := m.Object(expr).(*types.Nil); nilCallback {
		return nil, Field{}, true
	}
	parameter, statements := m.Callback(expr)
	if parameter == nil || len(statements) > 1 {
		return nil, Field{}, false
	}
	if len(statements) == 0 {
		return nil, Field{}, true
	}
	mapping := ExpressionCall(statements[0])
	switch DirectFunction(m.Info, mapping, ProjectionsPath) {
	case "Map", "MapAs":
	default:
		return nil, Field{}, false
	}
	if len(mapping.Args) != 3 || m.Object(mapping.Args[0]) != parameter {
		return nil, Field{}, false
	}
	target, targetOK := m.PathField(mapping.Args[1], model)
	source, sourceOK := m.PathField(mapping.Args[2], event)
	return mapping, target, targetOK && sourceOK && types.Identical(target.Type, source.Type)
}
