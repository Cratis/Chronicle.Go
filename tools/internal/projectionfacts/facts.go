// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package projectionfacts resolves direct projection calls and field shapes for vet checks.
package projectionfacts

import (
	"go/ast"
	"go/token"
	"go/types"
	"regexp"
	"strconv"
	"strings"
)

// ProjectionsPath is the import path of the tracked builder API.
const ProjectionsPath = "github.com/cratis/chronicle.go/projections"

// SimpleName limits field paths to unambiguous single ASCII segments.
var SimpleName = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9]*$`)

// Index records local initializers and confined uses in one file.
type Index struct {
	Info         *types.Info
	initializers map[types.Object]*ast.CallExpr
	uses         map[types.Object]int
	handleReads  map[types.Object]int
	builds       map[types.Object]int
}

// IndexFile indexes local assignments, builder uses and known SDK handle reads.
func IndexFile(info *types.Info, file *ast.File) Index {
	return indexFile(info, file, Index.indexRead)
}

// IndexModelBoundFile indexes the direct reads of handles in model-bound options.
func IndexModelBoundFile(info *types.Info, file *ast.File) Index {
	return indexFile(info, file, Index.indexModelBoundRead)
}

func indexFile(info *types.Info, file *ast.File, indexRead func(Index, *ast.CallExpr)) Index {
	m := Index{Info: info, initializers: map[types.Object]*ast.CallExpr{}, uses: map[types.Object]int{}, handleReads: map[types.Object]int{}, builds: map[types.Object]int{}}
	for node := range ast.Preorder(file) {
		switch node := node.(type) {
		case *ast.Ident:
			if obj := info.Uses[node]; obj != nil {
				m.uses[obj]++
			}
		case *ast.AssignStmt:
			if id, call := Initializer(node); id != nil {
				m.initializers[info.Defs[id]] = call
			}
		case *ast.CallExpr:
			indexRead(m, node)
		}
	}
	return m
}

// SDK handles are immutable values. Count only known reads, so other uses (even
// taking an address or overwriting the local variable) make its shape unknown.
func (m Index) indexRead(call *ast.CallExpr) {
	switch DirectFunction(m.Info, call, ProjectionsPath) {
	case "NewBuilder", "From":
		if len(call.Args) >= 2 {
			m.handleReads[m.Object(call.Args[1])]++
		}
	}
	if selector, ok := call.Fun.(*ast.SelectorExpr); ok && len(call.Args) == 0 && selector.Sel.Name == "Build" {
		m.builds[m.Object(selector.X)]++
	}
}

func (m Index) indexModelBoundRead(call *ast.CallExpr) {
	switch DirectFunction(m.Info, call, ProjectionsPath) {
	case "ModelBound", "FromEvent":
		m.handleReads[m.Object(call.Args[0])]++
	case "BindEvent":
		m.handleReads[m.Object(call.Args[1])]++
	}
}

// DirectDefinitionType resolves an unmodified handle from a direct, optionless
// declaration, including its registry form. Unknown uses make the handle opaque.
func (m Index) DirectDefinitionType(expr ast.Expr, pkgPath, registration string) types.Type {
	if typ := m.HandleType(expr, pkgPath); typ != nil {
		return typ
	}
	obj := m.Object(expr)
	call := m.initializers[obj]
	if obj == nil || m.uses[obj] != m.handleReads[obj] ||
		DirectFunction(m.Info, call, "github.com/cratis/chronicle.go") != registration || len(call.Args) != 1 {
		return nil
	}
	return TypeArgument(obj.Type(), 0)
}

// AutoMapRoot reports whether a root builder has provably enabled AutoMap.
func (m Index) AutoMapRoot(call *ast.CallExpr) bool {
	if DirectFunction(m.Info, call, ProjectionsPath) != "NewBuilder" || len(call.Args) < 2 {
		return false
	}
	for _, expr := range call.Args[2:] {
		option, _ := expr.(*ast.CallExpr)
		if DirectFunction(m.Info, option, ProjectionsPath) != "AutoMap" {
			return false
		}
	}
	return true
}

// PathName resolves a Path call with a literal, flat property name.
func (m Index) PathName(expr ast.Expr) string {
	call, _ := expr.(*ast.CallExpr)
	if DirectFunction(m.Info, call, ProjectionsPath) != "Path" || len(call.Args) != 1 {
		return ""
	}
	literal, ok := call.Args[0].(*ast.BasicLit)
	if !ok || literal.Kind != token.STRING {
		return ""
	}
	name, err := strconv.Unquote(literal.Value)
	if err != nil || !SimpleName.MatchString(name) {
		return ""
	}
	switch strings.ToLower(name) {
	case "id", "true", "false":
		return ""
	}
	return name
}

// HandleType resolves a local unmodified handle defined directly without options.
func (m Index) HandleType(expr ast.Expr, pkgPath string) types.Type {
	obj := m.Object(expr)
	call := m.initializers[obj]
	if obj == nil || m.uses[obj] != m.handleReads[obj] || DirectFunction(m.Info, call, pkgPath) != "Define" || len(call.Args) != 0 {
		return nil
	}
	return TypeArgument(obj.Type(), 0)
}

// PlainScalar reports whether a type is a supported builtin scalar.
func PlainScalar(t types.Type) bool {
	basic, ok := types.Unalias(t).(*types.Basic)
	if !ok {
		return false
	}
	switch basic.Kind() {
	case types.String, types.Bool, types.Int, types.Int8, types.Int16, types.Int32, types.Int64,
		types.Uint, types.Uint8, types.Uint16, types.Uint32, types.Uint64, types.Float32, types.Float64:
		return true
	default:
		return false
	}
}

// Initializer reads the first variable and call of a direct short declaration.
func Initializer(stmt ast.Stmt) (*ast.Ident, *ast.CallExpr) {
	assignment, ok := stmt.(*ast.AssignStmt)
	if !ok || assignment.Tok != token.DEFINE || len(assignment.Rhs) != 1 {
		return nil, nil
	}
	id, _ := assignment.Lhs[0].(*ast.Ident)
	call, _ := assignment.Rhs[0].(*ast.CallExpr)
	return id, call
}

// ExpressionCall returns a call used as a standalone statement.
func ExpressionCall(stmt ast.Stmt) *ast.CallExpr {
	if expr, ok := stmt.(*ast.ExprStmt); ok {
		call, _ := expr.X.(*ast.CallExpr)
		return call
	}
	return nil
}

// Object resolves an identifier expression to its declared object.
func (m Index) Object(expr ast.Expr) types.Object {
	id, _ := expr.(*ast.Ident)
	return m.Info.Uses[id]
}

// TypeArgument returns a type argument of an instantiated named type, if present.
func TypeArgument(t types.Type, i int) types.Type {
	if named, ok := types.Unalias(t).(*types.Named); ok && named.TypeArgs().Len() > i {
		return named.TypeArgs().At(i)
	}
	return nil
}

// DirectFunction resolves a direct (possibly generic) package function call.
func DirectFunction(info *types.Info, call *ast.CallExpr, pkgPath string) string {
	if call == nil || call.Ellipsis.IsValid() {
		return ""
	}
	fun := call.Fun
	switch generic := fun.(type) {
	case *ast.IndexExpr:
		fun = generic.X
	case *ast.IndexListExpr:
		fun = generic.X
	}
	if selector, ok := fun.(*ast.SelectorExpr); ok {
		fun = selector.Sel
	}
	id, _ := fun.(*ast.Ident)
	obj, ok := info.Uses[id].(*types.Func)
	if !ok || obj.Pkg() == nil || obj.Pkg().Path() != pkgPath || obj.Parent() != obj.Pkg().Scope() {
		return ""
	}
	return obj.Name()
}

// OnlyBuildAnd checks for a single Build call and the stated number of other uses.
func (m Index) OnlyBuildAnd(builder types.Object, count int) bool {
	return m.uses[builder] == count+1 && m.builds[builder] == 1
}
