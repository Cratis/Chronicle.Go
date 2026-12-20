// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package redundantmapping checks explicit mappings already supplied by AutoMap.
package redundantmapping

import (
	"go/ast"
	"go/types"

	"github.com/cratis/chronicle.go/tools/internal/projectionfacts"
	"golang.org/x/tools/go/analysis"
)

const (
	sdkPath         = "github.com/cratis/chronicle.go/"
	projectionsPath = sdkPath + "projections"
	code            = "CHR0029"
	message         = code + ": AutoMap already maps this same-name field; remove the explicit mapping"
)

// Analyzer reports direct root mappings that duplicate AutoMap.
var Analyzer = &analysis.Analyzer{
	Name: "chronicleredundantmapping",
	Doc:  "check Chronicle projection mappings for redundant same-name copies",
	Run:  run,
}

type matcher struct{ projectionfacts.Index }

func run(pass *analysis.Pass) (any, error) {
	for _, file := range pass.Files {
		if ast.IsGenerated(file) {
			continue
		}
		m := matcher{projectionfacts.IndexFile(pass.TypesInfo, file)}
		for node := range ast.Preorder(file) {
			if block, ok := node.(*ast.BlockStmt); ok {
				m.inspectBlock(pass, block)
			}
		}
	}
	return nil, nil
}

func (m matcher) inspectBlock(pass *analysis.Pass, block *ast.BlockStmt) {
	for i := 1; i < len(block.List); i++ {
		from := projectionfacts.ExpressionCall(block.List[i])
		if projectionfacts.DirectFunction(m.Info, from, projectionsPath) != "From" || len(from.Args) != 3 {
			continue
		}
		// A fresh root followed by one subscription and used only for From and
		// Build cannot have inherited or changed AutoMap, exclusions or other writes.
		id, root := projectionfacts.Initializer(block.List[i-1])
		builder := m.Object(from.Args[0])
		if builder == nil || id == nil || m.Info.Defs[id] != builder || !m.OnlyBuildAnd(builder, 1) || !m.AutoMapRoot(root) {
			continue
		}
		if mapping := m.redundantMap(root.Args[1], from.Args[1], from.Args[2]); mapping != nil {
			pass.Report(analysis.Diagnostic{Pos: mapping.Pos(), End: mapping.End(), Category: code, URL: "#" + code, Message: message})
		}
	}
}

func (m matcher) redundantMap(model, event, callback ast.Expr) *ast.CallExpr {
	body, ok := callback.(*ast.FuncLit)
	if !ok || len(body.Body.List) != 1 || len(body.Type.Params.List) != 1 || len(body.Type.Params.List[0].Names) != 1 {
		return nil
	}
	mapping := projectionfacts.ExpressionCall(body.Body.List[0])
	switch projectionfacts.DirectFunction(m.Info, mapping, projectionsPath) {
	case "Map", "MapAs":
	default:
		return nil
	}
	parameter := m.Info.Defs[body.Type.Params.List[0].Names[0]]
	if len(mapping.Args) != 3 || m.Object(mapping.Args[0]) != parameter {
		return nil
	}
	name := m.PathName(mapping.Args[1])
	valueType := projectionfacts.TypeArgument(m.Info.TypeOf(mapping.Args[1]), 1)
	if name == "" || name != m.PathName(mapping.Args[2]) || !types.Identical(valueType, projectionfacts.TypeArgument(m.Info.TypeOf(mapping.Args[2]), 1)) {
		return nil
	}
	modelTagged, modelFound := matchingField(m.HandleType(model, sdkPath+"readmodels"), name, valueType)
	eventTagged, eventFound := matchingField(m.HandleType(event, sdkPath+"events"), name, valueType)
	// A later naming policy can rename untagged fields but not explicit JSON names.
	if !modelFound || !eventFound || modelTagged != eventTagged {
		return nil
	}
	return mapping
}

// Limit the proof to flat primitive schemas without custom serialization,
// projection directives or ambiguous kernel (case-insensitive) field names.
func matchingField(t types.Type, path string, valueType types.Type) (tagged, found bool) {
	for _, field := range projectionfacts.FlatFields(t, projectionfacts.PlainScalar, false) {
		if field.Name == path && types.Identical(field.Type, valueType) {
			return field.Tagged, true
		}
	}
	return false, false
}
