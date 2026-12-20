// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package eventnullability checks for implicitly optional fields on direct Chronicle events.
package eventnullability

import (
	"cmp"
	"go/ast"
	"go/types"
	"slices"
	"strconv"
	"strings"

	"github.com/cratis/chronicle.go/declarations"
	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/types/typeutil"
)

const (
	sdkPath = "github.com/cratis/chronicle.go"
	code    = "CHR0012"
	message = code + ": nullable event field can be absent; use a required field or mark intentional omission with omitempty"
)

// Analyzer advises on pointer fields whose optionality is implicit in the type.
var Analyzer = &analysis.Analyzer{
	Name: "chronicleeventnullability",
	Doc:  "check directly declared Chronicle events for implicitly optional pointer fields",
	Run:  run,
}

func run(pass *analysis.Pass) (any, error) {
	structs := localStructs(pass)
	for _, file := range pass.Files {
		for node := range ast.Preorder(file) {
			if call, ok := node.(*ast.CallExpr); ok {
				inspectDeclaration(pass, call, structs)
			}
		}
	}
	return nil, nil
}

func localStructs(pass *analysis.Pass) map[*types.Named]*ast.StructType {
	structs := make(map[*types.Named]*ast.StructType)
	for _, file := range pass.Files {
		for node := range ast.Preorder(file) {
			if spec, ok := node.(*ast.TypeSpec); ok {
				indexStruct(pass, spec, structs)
			}
		}
	}
	return structs
}

func indexStruct(pass *analysis.Pass, spec *ast.TypeSpec, structs map[*types.Named]*ast.StructType) {
	shape, ok := spec.Type.(*ast.StructType)
	if !ok || spec.TypeParams != nil {
		return
	}
	typ, ok := pass.TypesInfo.TypeOf(spec.Name).(*types.Named)
	if ok && plainLocalType(typ, pass.Pkg) {
		structs[typ] = shape
	}
}

func plainLocalType(typ *types.Named, pkg *types.Package) bool {
	return typ.Obj().Parent() == pkg.Scope() && typ.NumMethods() == 0
}

func inspectDeclaration(pass *analysis.Pass, call *ast.CallExpr, structs map[*types.Named]*ast.StructType) {
	index, ok := call.Fun.(*ast.IndexExpr)
	if !ok || !directEventDeclaration(pass.TypesInfo, call) {
		return
	}
	typ, _ := pass.TypesInfo.TypeOf(index.Index).(*types.Named)
	shape, ok := structs[typ]
	if !ok {
		return
	}
	delete(structs, typ) // A repeated declaration cannot re-report the field.
	for _, field := range implicitPointers(pass.TypesInfo, shape) {
		pass.Report(analysis.Diagnostic{Pos: field.Pos(), End: field.End(), Category: code, Message: message})
	}
}

func directEventDeclaration(info *types.Info, call *ast.CallExpr) bool {
	fn := typeutil.StaticCallee(info, call)
	if fn == nil || fn.Pkg() == nil {
		return false
	}
	switch fn.Pkg().Path() {
	case sdkPath + "/events":
		return fn.Name() == "Define" && len(call.Args) == 0
	case sdkPath:
		return fn.Name() == "RegisterEvent" && len(call.Args) == 1 && freshRegistry(info, call.Args[0])
	default:
		return false
	}
}

func freshRegistry(info *types.Info, argument ast.Expr) bool {
	call, ok := ast.Unparen(argument).(*ast.CallExpr)
	if !ok || len(call.Args) != 0 {
		return false
	}
	fn := typeutil.StaticCallee(info, call)
	return fn != nil && fn.Pkg() != nil && fn.Pkg().Path() == sdkPath && fn.Name() == "NewRegistry"
}

// implicitPointers requires the entire default wire shape to be known, not just
// a pointer token. Other fields could make the event declaration invalid.
func implicitPointers(info *types.Info, shape *ast.StructType) []*ast.Ident {
	var properties []string
	var pointers []*ast.Ident
	for _, field := range shape.Fields.List {
		property, implicit, ok := inspectField(info, field)
		if !ok {
			return nil
		}
		if property == "" {
			continue
		}
		if !plainPropertyName(property, properties) {
			return nil
		}
		properties = append(properties, property)
		if implicit {
			pointers = append(pointers, field.Names[0])
		}
	}
	return pointers
}

func inspectField(info *types.Info, field *ast.Field) (property string, implicit, ok bool) {
	if len(field.Names) != 1 {
		return "", false, false // No promotion or shared field declarations.
	}
	tag, ok := readFieldTag(field.Tag)
	if !ok {
		return "", false, false
	}
	name := field.Names[0]
	if !name.IsExported() || tag.name == "-" {
		return "", false, true
	}
	pointer, scalar := scalarField(info.TypeOf(field.Type))
	return cmp.Or(tag.name, name.Name), pointer && !tag.omit, scalar
}

func scalarField(typ types.Type) (pointer, scalar bool) {
	if p, ok := typ.(*types.Pointer); ok {
		pointer, typ = true, p.Elem()
	}
	basic, ok := typ.(*types.Basic)
	const scalars = types.IsBoolean | types.IsInteger | types.IsFloat | types.IsString
	return pointer, ok && basic.Kind() != types.Uintptr && basic.Info()&scalars != 0
}

func plainPropertyName(name string, properties []string) bool {
	return name != "Week" && !strings.Contains(name, ".") && declarations.Path(name) &&
		!slices.ContainsFunc(properties, func(other string) bool { return strings.EqualFold(other, name) })
}

type jsonFieldTag struct {
	name string
	omit bool
}

func readFieldTag(literal *ast.BasicLit) (jsonFieldTag, bool) {
	if literal == nil {
		return jsonFieldTag{}, true
	}
	raw, err := strconv.Unquote(literal.Value)
	if err != nil {
		return jsonFieldTag{}, false
	}
	return parseFieldTag(strings.TrimLeft(raw, " "))
}

func parseFieldTag(raw string) (jsonFieldTag, bool) {
	var tag jsonFieldTag
	seen := make(map[string]bool, 2)
	for raw != "" {
		key, tail, _ := strings.Cut(raw, ":")
		value, rest, ok := quotedValue(tail)
		if !ok || seen[key] {
			return jsonFieldTag{}, false
		}
		if !tag.apply(key, value) {
			return jsonFieldTag{}, false
		}
		seen[key], raw = true, strings.TrimLeft(rest, " ")
	}
	return tag, true
}

func quotedValue(tail string) (value, rest string, ok bool) {
	if !strings.HasPrefix(tail, `"`) {
		return "", "", false
	}
	quoted, err := strconv.QuotedPrefix(tail)
	if err != nil {
		return "", "", false
	}
	value, err = strconv.Unquote(quoted)
	rest = tail[len(quoted):]
	return value, rest, err == nil && (rest == "" || strings.HasPrefix(rest, " "))
}

func (t *jsonFieldTag) apply(key, value string) bool {
	switch key {
	case "chronicle":
		// Any directive may alter admission; the tag grammar is owned by the SDK.
		directives, err := declarations.Parse(declarations.V1, value)
		return err == nil && len(directives) == 0
	case "json":
		name, options, hasOptions := strings.Cut(value, ",")
		t.name, t.omit = name, hasOptions
		return !hasOptions || omissionOptions(options)
	default:
		return false
	}
}

func omissionOptions(options string) bool {
	for option := range strings.SplitSeq(options, ",") {
		if option != "omitempty" && option != "omitzero" {
			return false
		}
	}
	return true
}
