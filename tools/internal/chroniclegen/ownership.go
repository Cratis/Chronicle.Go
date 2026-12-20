// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen

import (
	"errors"
	"fmt"
	"go/ast"
	"go/types"
	"io"

	"golang.org/x/tools/go/packages"
)

func validateOutputPackages(loaded []*packages.Package, stderr io.Writer) error {
	var diagnostics []diagnostic
	var failures error
	for _, pkg := range loaded {
		// Generated handles can complete inference for handwritten calls
		// that could not be checked for duplicate ownership with the stub.
		diagnostics = append(diagnostics, checkOutputOwnership(pkg)...)
		failures = errors.Join(failures, packageErrors(pkg))
	}
	if len(diagnostics) != 0 {
		return reportDiagnostics(stderr, diagnostics)
	}
	return failures
}

func checkOutputOwnership(pkg *packages.Package) []diagnostic {
	if pkg.TypesInfo == nil {
		return nil
	}
	a := readArtifacts(pkg)
	if len(a.artifacts) != 0 {
		a.checkManualCalls()
	}
	return a.issues
}

func (a *analysis) checkManualCalls() {
	for _, file := range a.handwritten {
		ast.Inspect(file, func(node ast.Node) bool {
			if call, ok := node.(*ast.CallExpr); ok {
				a.checkManualCall(call)
			}
			return true
		})
	}
}

func (a *analysis) checkManualCall(call *ast.CallExpr) {
	id := calledIdentifier(call.Fun)
	if id == nil {
		return
	}
	info := a.pkg.TypesInfo
	kind, ok := sdkRegistrationKind(info.Uses[id])
	if !ok {
		return
	}
	instance, ok := info.Instances[id]
	if !ok || instance.TypeArgs.Len() == 0 {
		return
	}
	if marked, found := a.markedRegistration(instance.TypeArgs.At(0), kind); found {
		a.report(id.Pos(), "CHG005", fmt.Sprintf("%s is manually registered here and marked at %s", marked.name, a.pkg.Fset.PositionFor(marked.pos, false)))
	}
}

func (a *analysis) markedRegistration(argument types.Type, kind artifactKind) (artifact, bool) {
	// Events and read models use their struct types as registration arguments.
	if _, pointer := types.Unalias(argument).(*types.Pointer); pointer && !kind.needsConstructor() {
		return artifact{}, false
	}
	marked, found := a.artifacts[localTypeName(argument, a.pkg.Types)]
	return marked, found && sameRegistrationKind(kind, marked.kind)
}

func localTypeName(t types.Type, pkg *types.Package) string {
	t = types.Unalias(t)
	if ptr, ok := t.(*types.Pointer); ok {
		t = types.Unalias(ptr.Elem())
	}
	if named, ok := t.(*types.Named); ok && named.Obj().Pkg() == pkg {
		return named.Obj().Name()
	}
	return ""
}

func sdkRegistrationKind(obj types.Object) (artifactKind, bool) {
	fn, ok := obj.(*types.Func)
	if !ok {
		return 0, false
	}
	if pkg := fn.Pkg(); pkg == nil || pkg.Path() != sdkPath {
		return 0, false
	}
	switch fn.Name() {
	case "RegisterEvent", "RegisterEventGeneration":
		return currentEvent, true
	case "RegisterReadModel":
		return readModel, true
	case "RegisterReducer":
		return reducer, true
	case "RegisterReactor":
		return reactor, true
	default:
		return 0, false
	}
}

func sameRegistrationKind(registered, marked artifactKind) bool {
	return registered == marked || (registered == currentEvent && marked == historicalEvent)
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
