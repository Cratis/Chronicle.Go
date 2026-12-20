// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package modelmappingsource checks for model-bound fields without mapping sources.
package modelmappingsource

import (
	"fmt"
	"go/ast"
	"strings"

	"github.com/cratis/chronicle.go/declarations"
	"github.com/cratis/chronicle.go/tools/internal/projectionfacts"
	"golang.org/x/tools/go/analysis"
)

const code = "CHR0024"

// Analyzer reports unmapped scalar fields in a proven model-bound root.
var Analyzer = &analysis.Analyzer{
	Name: "chroniclemodelmappingsource",
	Doc:  "check model-bound read model fields for an explicit mapping or an AutoMap source",
	Run:  run,
}

func run(pass *analysis.Pass) (any, error) {
	for _, file := range pass.Files {
		if ast.IsGenerated(file) {
			continue
		}
		facts := projectionfacts.IndexModelBoundFile(pass.TypesInfo, file)
		for node := range ast.Preorder(file) {
			if call, ok := node.(*ast.CallExpr); ok && projectionfacts.DirectFunction(pass.TypesInfo, call, projectionfacts.ProjectionsPath) == "ModelBound" {
				checkModel(pass, facts, call)
			}
		}
	}
	return nil, nil
}

func checkModel(pass *analysis.Pass, facts projectionfacts.Index, call *ast.CallExpr) {
	model := facts.DirectDefinitionType(call.Args[0], projectionfacts.ModelPackage, "RegisterReadModel")
	if model == nil {
		return
	}
	fields := projectionfacts.FlatModelFields(model)
	if len(fields) == 0 {
		return
	}
	sources, ok := directSources(facts, call.Args[1:])
	if !ok {
		return
	}
	candidates, ok := sources.unmappedFields(fields)
	if !ok || len(sources.subscribed) == 0 {
		return
	}
	for _, field := range candidates {
		if !sources.autoMap || !sources.hasAutoMapSource(field.Name) {
			pass.Report(analysis.Diagnostic{
				Pos: call.Pos(), End: call.End(), Category: code, URL: "#" + code,
				Message: fmt.Sprintf("%s: read model field %s has no mapping source; add an explicit mapping or a same-named AutoMap source", code, field.GoName),
			})
		}
	}
}

func (s sources) unmappedFields(fields []projectionfacts.Field) ([]projectionfacts.Field, bool) {
	var candidates []projectionfacts.Field
	for _, field := range fields {
		directives, err := declarations.Parse(declarations.V1, field.Chronicle)
		if err != nil || declarations.Validate(declarations.Model, directives) != nil || !s.addTaggedSubscriptions(directives) {
			return nil, false
		}
		// Tagged fields may be explicitly mapped, intentionally excluded, or metadata
		// such as the key. Do not report those fields in this scalar-root check.
		if len(directives) == 0 && !strings.EqualFold(field.GoName, "id") {
			candidates = append(candidates, field)
		}
	}
	return candidates, true
}

func (s sources) hasAutoMapSource(name string) bool {
	for _, fields := range s.subscribed {
		for _, field := range fields {
			if strings.EqualFold(field.Name, name) {
				return true
			}
		}
	}
	return false
}
