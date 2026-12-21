// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package childcollectionautomap checks for unmapped collections on projection children.
package childcollectionautomap

import (
	"fmt"
	"go/ast"
	"go/types"
	"strings"

	"github.com/cratis/chronicle.go/tools/internal/projectionfacts"
	"golang.org/x/tools/go/analysis"
)

const code = "CHR0030"

// Analyzer reports child collections that have no AutoMap source.
var Analyzer = &analysis.Analyzer{
	Name: "chroniclechildcollectionautomap",
	Doc:  "check Chronicle projection children for collections with no AutoMap source",
	Run:  run,
}

func run(pass *analysis.Pass) (any, error) {
	for _, file := range pass.Files {
		if ast.IsGenerated(file) {
			continue
		}
		m := projectionfacts.IndexFile(pass.TypesInfo, file)
		for node := range ast.Preorder(file) {
			if block, ok := node.(*ast.BlockStmt); ok {
				for i := range block.List {
					model, calls := m.RootCalls(block.List[i:], "Children")
					if len(calls) == 1 {
						checkChild(pass, m, model, calls[0])
					}
				}
			}
		}
	}
	return nil, nil
}

func checkChild(pass *analysis.Pass, m projectionfacts.Index, model types.Type, children *ast.CallExpr) {
	if len(children.Args) != 3 {
		return
	}
	param, body := m.Callback(children.Args[2])
	if param == nil || len(body) != 1 {
		return
	}
	// A single child From cannot be supplemented by another event, a
	// structural mapping, or settings that override the parent's AutoMap.
	from := projectionfacts.ExpressionCall(body[0])
	if projectionfacts.DirectFunction(m.Info, from, projectionfacts.ProjectionsPath) != "From" || len(from.Args) != 3 || m.Object(from.Args[0]) != param {
		return
	}
	child := resolveChild(m, model, children.Args[1])
	if child == nil {
		return
	}
	event, ok := types.Unalias(m.HandleType(from.Args[1], projectionfacts.EventPackage)).(*types.Named)
	if !ok {
		return
	}
	fields := projectionfacts.FlatFields(event, scalarOrCollection, false)
	if fields == nil {
		return
	}
	_, target, ok := m.CopyMapping(from.Args[2], child, fields)
	if !ok {
		return
	}
	reportUnmapped(pass, children, child, fields, target.Name, event.Obj().Name())
}

func resolveChild(m projectionfacts.Index, model types.Type, path ast.Expr) []projectionfacts.Field {
	value := projectionfacts.TypeArgument(m.Info.TypeOf(path), 1)
	child := collectionElement(value)
	if child == nil || types.Identical(child, model) {
		return nil
	}
	// Only the selected child may have an object shape at the root. Other
	// structural fields and projection tags are deliberately unknown here.
	root := projectionfacts.FlatFields(model, func(t types.Type) bool {
		return types.Identical(t, value) || scalarOrCollection(t)
	}, false)
	if _, ok := m.PathField(path, root); !ok {
		return nil
	}
	fields := projectionfacts.FlatFields(child, scalarOrCollection, true)
	for _, field := range fields {
		// An Id field is conventionally the child key; Go requires a
		// scalar key when no other identity is supplied.
		if strings.EqualFold(field.GoName, "Id") && !projectionfacts.PlainScalar(field.Type) {
			return nil
		}
	}
	return fields
}

func reportUnmapped(pass *analysis.Pass, call *ast.CallExpr, model, event []projectionfacts.Field, target, eventName string) {
	covered := make(map[string]bool, len(event)+1)
	for _, field := range event {
		covered[strings.ToLower(field.Name)] = true
	}
	covered[strings.ToLower(target)] = true
	for _, field := range model {
		if collectionElement(field.Type) != nil && !field.Excluded && !covered[strings.ToLower(field.Name)] {
			pass.Report(analysis.Diagnostic{
				Pos: call.Pos(), End: call.End(), Category: code, URL: "#" + code,
				Message: fmt.Sprintf("%s: child collection %s has no matching field on %s and no explicit mapping", code, field.Name, eventName),
			})
		}
	}
}

func scalarOrCollection(t types.Type) bool {
	if projectionfacts.PlainScalar(t) {
		return true
	}
	element := collectionElement(t)
	return element != nil && (projectionfacts.PlainScalar(element) || projectionfacts.FlatFields(element, projectionfacts.PlainScalar, false) != nil)
}

func collectionElement(t types.Type) types.Type {
	var element types.Type
	switch t := types.Unalias(t).(type) {
	case *types.Slice:
		element = t.Elem()
	case *types.Array:
		element = t.Elem()
	}
	// Binary fields have a different kernel projection contract.
	if types.Identical(element, types.Typ[types.Uint8]) {
		return nil
	}
	return element
}
