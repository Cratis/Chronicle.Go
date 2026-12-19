// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen

import (
	"fmt"
	"go/ast"
	"go/types"
)

func (a *eventAnalysis) checkManualCalls() {
	for _, file := range a.pkg.Syntax {
		ast.Inspect(file, func(node ast.Node) bool {
			if call, ok := node.(*ast.CallExpr); ok {
				a.checkManualCall(call)
			}
			return true
		})
	}
}

func (a *eventAnalysis) checkManualCall(call *ast.CallExpr) {
	id := calledIdentifier(call.Fun)
	if id == nil {
		return
	}
	info := a.pkg.TypesInfo
	if !isSDKEventRegistration(info.Uses[id]) {
		return
	}
	instance, ok := info.Instances[id]
	if !ok || instance.TypeArgs.Len() == 0 {
		return
	}
	named, ok := types.Unalias(instance.TypeArgs.At(0)).(*types.Named)
	if !ok || named.Obj().Pkg() != a.pkg.Types {
		return
	}
	if marked, found := a.events[named.Obj().Name()]; found {
		a.report(id.Pos(), "CHG005", fmt.Sprintf("%s is manually registered here and marked at %s", marked.name, a.pkg.Fset.PositionFor(marked.pos, false)))
	}
}

func isSDKEventRegistration(obj types.Object) bool {
	fn, ok := obj.(*types.Func)
	if !ok || fn.Pkg() == nil || fn.Pkg().Path() != sdkPath {
		return false
	}
	return fn.Name() == "RegisterEvent" || fn.Name() == "RegisterEventGeneration"
}

func calledIdentifier(expr ast.Expr) *ast.Ident {
	switch fun := ast.Unparen(expr).(type) {
	case *ast.IndexExpr:
		return calledIdentifier(fun.X)
	case *ast.IndexListExpr:
		return calledIdentifier(fun.X)
	case *ast.SelectorExpr:
		return fun.Sel
	case *ast.Ident:
		return fun
	default:
		return nil
	}
}
