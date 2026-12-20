// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package eventalias checks for unbound model-bound projection event aliases.
package eventalias

import (
	"fmt"
	"go/ast"
	"go/constant"
	"go/types"
	"strings"

	"github.com/cratis/chronicle.go/declarations"
	"github.com/cratis/chronicle.go/tools/internal/projectionfacts"
	"golang.org/x/tools/go/analysis"
)

const code = "CHR0003"

// Analyzer reports missing explicit event alias bindings.
var Analyzer = &analysis.Analyzer{
	Name: "chronicleeventalias",
	Doc:  "check model-bound projection tags for event aliases missing from the declaration",
	Run:  run,
}

func run(pass *analysis.Pass) (any, error) {
	for _, file := range pass.Files {
		if !ast.IsGenerated(file) {
			checkFile(pass, file)
		}
	}
	return nil, nil
}

func checkFile(pass *analysis.Pass, file *ast.File) {
	facts := projectionfacts.IndexModelBoundFile(pass.TypesInfo, file)
	for node := range ast.Preorder(file) {
		call, _ := node.(*ast.CallExpr)
		if projectionfacts.DirectFunction(pass.TypesInfo, call, projectionfacts.ProjectionsPath) == "ModelBound" {
			checkDeclaration(pass, facts, call)
		}
	}
}

func checkDeclaration(pass *analysis.Pass, facts projectionfacts.Index, call *ast.CallExpr) {
	model := facts.DirectDefinitionType(call.Args[0], projectionfacts.ModelPackage, "RegisterReadModel")
	fields := projectionfacts.FlatModelFields(model)
	if len(fields) == 0 {
		return
	}
	aliases, ok := knownBindings(pass.TypesInfo, call.Args[1:])
	if !ok {
		return
	}
	type unbound struct{ field, alias string }
	var missing []unbound
	for _, field := range fields {
		directives, err := declarations.Parse(declarations.V1, field.Chronicle)
		if err != nil || declarations.Validate(declarations.Model, directives) != nil {
			return
		}
		if alias := unboundAlias(directives, aliases); alias != "" {
			missing = append(missing, unbound{field.GoName, alias})
		}
	}
	for _, ref := range missing {
		pass.Report(analysis.Diagnostic{
			Pos: call.Pos(), End: call.End(), Category: code, URL: "#" + code,
			Message: fmt.Sprintf("%s: field %s uses an unbound event alias %s; supply a matching projections.BindEvent option", code, ref.field, ref.alias),
		})
	}
}

// The catalog cannot supply @aliases; only the declaration's BindEvent options
// can. An unrecognized option or non-constant alias makes the bindings unknown.
func knownBindings(info *types.Info, options []ast.Expr) (map[string]bool, bool) {
	aliases := make(map[string]bool)
	for _, option := range options {
		call, _ := option.(*ast.CallExpr)
		switch projectionfacts.DirectFunction(info, call, projectionfacts.ProjectionsPath) {
		case "AutoMap", "NoAutoMap", "FromEvent":
		case "BindEvent":
			alias := constantAlias(info.Types[call.Args[0]].Value)
			if alias == "" || aliases[alias] {
				return nil, false
			}
			aliases[alias] = true
		default:
			return nil, false
		}
	}
	return aliases, true
}

func constantAlias(value constant.Value) string {
	if value == nil || value.Kind() != constant.String {
		return ""
	}
	alias := constant.StringVal(value)
	if !declarations.Path(alias) || strings.Contains(alias, ".") {
		return ""
	}
	return "@" + alias
}

func unboundAlias(directives []declarations.Directive, aliases map[string]bool) string {
	for _, directive := range directives {
		switch directive.Name {
		case "set", "context", "value", "add", "subtract", "increment", "decrement", "count", "clear":
			ref := directive.Args[0].Value // The shared validator checks this positional argument.
			if ref.Kind != declarations.Name || aliases[ref.Text] {
				continue
			}
			if strings.HasPrefix(ref.Text, "@") {
				return ref.Text
			}
		}
	}
	return ""
}
