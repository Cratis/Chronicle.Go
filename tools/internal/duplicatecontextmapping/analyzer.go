// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package duplicatecontextmapping checks for shadowed model-bound context mappings.
package duplicatecontextmapping

import (
	"go/ast"
	"reflect"
	"strconv"
	"strings"

	"github.com/cratis/chronicle.go/declarations"
	"golang.org/x/tools/go/analysis"
)

const code = "CHR0040"

// Analyzer reports a field tag with more than one context mapping for the same event.
var Analyzer = &analysis.Analyzer{
	Name: "chronicleduplicatecontextmapping",
	Doc:  "check Chronicle field tags for context mappings shadowed by another context mapping for the same event",
	Run:  run,
}

func run(pass *analysis.Pass) (any, error) {
	for _, file := range pass.Files {
		if ast.IsGenerated(file) {
			continue
		}
		for node := range ast.Preorder(file) {
			if shape, ok := node.(*ast.StructType); ok {
				checkFields(pass, shape)
			}
		}
	}
	return nil, nil
}

func checkFields(pass *analysis.Pass, shape *ast.StructType) {
	for _, field := range shape.Fields.List {
		if field.Tag == nil || !hasExportedName(field) || !hasDuplicateContext(field.Tag.Value) {
			continue
		}
		pass.Report(analysis.Diagnostic{
			Pos: field.Tag.Pos(), End: field.Tag.End(), Category: code, URL: "#" + code,
			Message: code + ": field has multiple context mappings for the same event; only the last context mapping can take effect",
		})
	}
}

func hasExportedName(field *ast.Field) bool {
	for _, name := range field.Names {
		if name.IsExported() {
			return true
		}
	}
	return false
}

func hasDuplicateContext(literal string) bool {
	raw, err := strconv.Unquote(literal)
	if err != nil {
		return false
	}
	tag := reflect.StructTag(raw)
	if name, _, _ := strings.Cut(tag.Get("json"), ","); name == "-" {
		return false
	}
	directives, err := declarations.Parse(declarations.V1, tag.Get("chronicle"))
	if err != nil || declarations.Validate(declarations.Model, directives) != nil {
		return false
	}
	seen := make(map[eventReference]bool)
	for _, directive := range directives {
		if directive.Name != "context" {
			continue
		}
		reference := contextEvent(directive.Args[0].Value)
		if seen[reference] {
			return true
		}
		seen[reference] = true
	}
	return false
}

// References that use different spellings (e.g. an alias and a bare name)
// need a frozen event catalog to tell whether they identify the same event.
type eventReference struct {
	form, name string
	generation uint64
}

func contextEvent(value declarations.Value) eventReference {
	if value.Kind == declarations.Name {
		return eventReference{name: value.Text}
	}
	ref := eventReference{form: value.Text, name: value.Args[0].Value.Text}
	if len(value.Args) == 2 {
		ref.generation, _ = strconv.ParseUint(value.Args[1].Value.Text, 10, 32) // Already validated.
	}
	return ref
}
