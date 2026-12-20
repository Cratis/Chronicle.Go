// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package redundantmapping checks explicit mappings already supplied by AutoMap.
package redundantmapping

import (
	"go/ast"
	"go/token"
	"go/types"
	"reflect"
	"regexp"
	"strconv"
	"strings"

	"golang.org/x/tools/go/analysis"
)

const (
	sdkPath         = "github.com/cratis/chronicle.go/"
	projectionsPath = sdkPath + "projections"
	code            = "CHR0029"
	message         = code + ": AutoMap already maps this same-name field; remove the explicit mapping"
)

var simpleName = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9]*$`)

// Analyzer reports direct root mappings that duplicate AutoMap.
var Analyzer = &analysis.Analyzer{
	Name: "chronicleredundantmapping",
	Doc:  "check Chronicle projection mappings for redundant same-name copies",
	Run:  run,
}

type matcher struct {
	info         *types.Info
	initializers map[types.Object]*ast.CallExpr
	uses         map[types.Object]int
	handleReads  map[types.Object]int
	builds       map[types.Object]int
}

func run(pass *analysis.Pass) (any, error) {
	for _, file := range pass.Files {
		if ast.IsGenerated(file) {
			continue
		}
		m := indexFile(pass.TypesInfo, file)
		for node := range ast.Preorder(file) {
			if block, ok := node.(*ast.BlockStmt); ok {
				m.inspectBlock(pass, block)
			}
		}
	}
	return nil, nil
}

func indexFile(info *types.Info, file *ast.File) matcher {
	m := matcher{info: info, initializers: map[types.Object]*ast.CallExpr{}, uses: map[types.Object]int{}, handleReads: map[types.Object]int{}, builds: map[types.Object]int{}}
	for node := range ast.Preorder(file) {
		switch node := node.(type) {
		case *ast.Ident:
			if obj := info.Uses[node]; obj != nil {
				m.uses[obj]++
			}
		case *ast.AssignStmt:
			if id, call := initializer(node); id != nil {
				m.initializers[info.Defs[id]] = call
			}
		case *ast.CallExpr:
			m.indexRead(node)
		}
	}
	return m
}

// SDK handles are immutable values. Count only known reads, so other uses (even
// taking an address or overwriting the local variable) make its shape unknown.
func (m matcher) indexRead(call *ast.CallExpr) {
	switch directFunction(m.info, call, projectionsPath) {
	case "NewBuilder", "From":
		if len(call.Args) >= 2 {
			m.handleReads[m.object(call.Args[1])]++
		}
	}
	if selector, ok := call.Fun.(*ast.SelectorExpr); ok && len(call.Args) == 0 && selector.Sel.Name == "Build" {
		m.builds[m.object(selector.X)]++
	}
}

func (m matcher) inspectBlock(pass *analysis.Pass, block *ast.BlockStmt) {
	for i := 1; i < len(block.List); i++ {
		from := expressionCall(block.List[i])
		if directFunction(m.info, from, projectionsPath) != "From" || len(from.Args) != 3 {
			continue
		}
		// A fresh root followed by one subscription and used only for From and
		// Build cannot have inherited or changed AutoMap, exclusions or other writes.
		id, root := initializer(block.List[i-1])
		builder := m.object(from.Args[0])
		if builder == nil || id == nil || m.info.Defs[id] != builder || m.uses[builder] != 2 || m.builds[builder] != 1 || !m.autoMapRoot(root) {
			continue
		}
		if mapping := m.redundantMap(root.Args[1], from.Args[1], from.Args[2]); mapping != nil {
			pass.Report(analysis.Diagnostic{Pos: mapping.Pos(), End: mapping.End(), Category: code, URL: "#" + code, Message: message})
		}
	}
}

func (m matcher) autoMapRoot(call *ast.CallExpr) bool {
	if directFunction(m.info, call, projectionsPath) != "NewBuilder" || len(call.Args) < 2 {
		return false
	}
	for _, expr := range call.Args[2:] {
		option, _ := expr.(*ast.CallExpr)
		if directFunction(m.info, option, projectionsPath) != "AutoMap" {
			return false
		}
	}
	return true
}

func (m matcher) redundantMap(model, event, callback ast.Expr) *ast.CallExpr {
	body, ok := callback.(*ast.FuncLit)
	if !ok || len(body.Body.List) != 1 || len(body.Type.Params.List) != 1 || len(body.Type.Params.List[0].Names) != 1 {
		return nil
	}
	mapping := expressionCall(body.Body.List[0])
	switch directFunction(m.info, mapping, projectionsPath) {
	case "Map", "MapAs":
	default:
		return nil
	}
	parameter := m.info.Defs[body.Type.Params.List[0].Names[0]]
	if len(mapping.Args) != 3 || m.object(mapping.Args[0]) != parameter {
		return nil
	}
	name := m.pathName(mapping.Args[1])
	valueType := typeArgument(m.info.TypeOf(mapping.Args[1]), 1)
	if name == "" || name != m.pathName(mapping.Args[2]) || !types.Identical(valueType, typeArgument(m.info.TypeOf(mapping.Args[2]), 1)) {
		return nil
	}
	modelTagged, modelFound := matchingField(m.handleType(model, sdkPath+"readmodels"), name, valueType)
	eventTagged, eventFound := matchingField(m.handleType(event, sdkPath+"events"), name, valueType)
	// A later naming policy can rename untagged fields but not explicit JSON names.
	if !modelFound || !eventFound || modelTagged != eventTagged {
		return nil
	}
	return mapping
}

func (m matcher) pathName(expr ast.Expr) string {
	call, _ := expr.(*ast.CallExpr)
	if directFunction(m.info, call, projectionsPath) != "Path" || len(call.Args) != 1 {
		return ""
	}
	literal, ok := call.Args[0].(*ast.BasicLit)
	if !ok || literal.Kind != token.STRING {
		return ""
	}
	name, err := strconv.Unquote(literal.Value)
	if err != nil || !simpleName.MatchString(name) {
		return ""
	}
	switch strings.ToLower(name) {
	case "id", "true", "false":
		return ""
	}
	return name
}

func (m matcher) handleType(expr ast.Expr, pkgPath string) types.Type {
	obj := m.object(expr)
	call := m.initializers[obj]
	if obj == nil || m.uses[obj] != m.handleReads[obj] || directFunction(m.info, call, pkgPath) != "Define" || len(call.Args) != 0 {
		return nil
	}
	return typeArgument(obj.Type(), 0)
}

// Limit the proof to flat primitive schemas without custom serialization,
// projection directives or ambiguous kernel (case-insensitive) field names.
func matchingField(t types.Type, path string, valueType types.Type) (tagged, found bool) {
	named, ok := types.Unalias(t).(*types.Named)
	if !ok || named.NumMethods() != 0 || named.TypeArgs().Len() != 0 {
		return false, false
	}
	shape, ok := named.Underlying().(*types.Struct)
	if !ok {
		return false, false
	}
	seen := make(map[string]bool, shape.NumFields())
	for i := range shape.NumFields() {
		field, tag := shape.Field(i), shape.Tag(i)
		name := field.Name()
		if !field.Exported() || field.Embedded() || !plainScalar(field.Type()) {
			return false, false
		}
		if tag != "" {
			name = reflect.StructTag(tag).Get("json")
			if tag != "json:"+strconv.Quote(name) {
				return false, false
			}
		}
		folded := strings.ToLower(name)
		if !simpleName.MatchString(name) || seen[folded] {
			return false, false
		}
		seen[folded] = true
		if name == path && types.Identical(field.Type(), valueType) {
			tagged, found = tag != "", true
		}
	}
	return tagged, found
}

func plainScalar(t types.Type) bool {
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

func initializer(stmt ast.Stmt) (*ast.Ident, *ast.CallExpr) {
	assignment, ok := stmt.(*ast.AssignStmt)
	if !ok || assignment.Tok != token.DEFINE || len(assignment.Rhs) != 1 {
		return nil, nil
	}
	id, _ := assignment.Lhs[0].(*ast.Ident)
	call, _ := assignment.Rhs[0].(*ast.CallExpr)
	return id, call
}

func expressionCall(stmt ast.Stmt) *ast.CallExpr {
	if expr, ok := stmt.(*ast.ExprStmt); ok {
		call, _ := expr.X.(*ast.CallExpr)
		return call
	}
	return nil
}

func (m matcher) object(expr ast.Expr) types.Object {
	id, _ := expr.(*ast.Ident)
	return m.info.Uses[id]
}

func typeArgument(t types.Type, i int) types.Type {
	if named, ok := types.Unalias(t).(*types.Named); ok && named.TypeArgs().Len() > i {
		return named.TypeArgs().At(i)
	}
	return nil
}

func directFunction(info *types.Info, call *ast.CallExpr, pkgPath string) string {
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
