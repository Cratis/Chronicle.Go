// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package automapcollision checks for cross-event AutoMap overwrites.
package automapcollision

import (
	"fmt"
	"go/ast"
	"go/types"
	"strings"

	"github.com/cratis/chronicle.go/tools/internal/projectionfacts"
	"golang.org/x/tools/go/analysis"
)

const code = "CHR0025"

// Analyzer reports a possible cross-event overwrite of an explicit mapping.
var Analyzer = &analysis.Analyzer{
	Name: "chronicleautomapcollision",
	Doc:  "check Chronicle projections for cross-event AutoMap overwrites",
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
					model, calls := m.RootCalls(block.List[i:], "From")
					if len(calls) >= 2 {
						checkRoot(pass, m, model, calls)
					}
				}
			}
		}
	}
	return nil, nil
}

type subscription struct {
	event   string
	fields  []projectionfacts.Field
	mapping *ast.CallExpr
	target  string
}

func checkRoot(pass *analysis.Pass, m projectionfacts.Index, model types.Type, calls []*ast.CallExpr) {
	fields := projectionfacts.FlatFields(model, projectionfacts.PlainScalar, true)
	if fields == nil {
		return
	}
	seen := make(map[string]bool, len(calls))
	subs := make([]subscription, 0, len(calls))
	for _, call := range calls {
		sub, ok := resolveSubscription(m, call, fields)
		if !ok || seen[sub.event] {
			return
		}
		seen[sub.event] = true
		subs = append(subs, sub)
	}
	for _, sub := range subs {
		if sub.target != "" {
			reportCollision(pass, sub, subs)
		}
	}
}

func resolveSubscription(m projectionfacts.Index, call *ast.CallExpr, model []projectionfacts.Field) (subscription, bool) {
	if len(call.Args) != 3 {
		return subscription{}, false
	}
	event, ok := types.Unalias(m.HandleType(call.Args[1], projectionfacts.EventPackage)).(*types.Named)
	if !ok {
		return subscription{}, false
	}
	fields := projectionfacts.FlatFields(event, projectionfacts.PlainScalar, false)
	if fields == nil {
		return subscription{}, false
	}
	sub := subscription{event: event.Obj().Name(), fields: fields}
	if _, nilCallback := m.Object(call.Args[2]).(*types.Nil); nilCallback {
		return sub, true
	}
	parameter, statements := m.Callback(call.Args[2])
	if parameter == nil || len(statements) > 1 {
		return subscription{}, false
	}
	if len(statements) == 0 {
		return sub, true
	}
	mapping := projectionfacts.ExpressionCall(statements[0])
	switch projectionfacts.DirectFunction(m.Info, mapping, projectionfacts.ProjectionsPath) {
	case "Map", "MapAs":
	default:
		return subscription{}, false
	}
	if len(mapping.Args) != 3 || m.Object(mapping.Args[0]) != parameter {
		return subscription{}, false
	}
	target, targetOK := m.PathField(mapping.Args[1], model)
	source, sourceOK := m.PathField(mapping.Args[2], fields)
	if !targetOK || !sourceOK || !types.Identical(target.Type, source.Type) {
		return subscription{}, false
	}
	sub.mapping = mapping
	if !target.Excluded {
		sub.target = target.Name
	}
	return sub, true
}

func reportCollision(pass *analysis.Pass, sub subscription, others []subscription) {
	for _, other := range others {
		// Explicit writes are scoped to a single event. Only a different
		// subscription can AutoMap over this write; this preview requires that
		// subscription to have no explicit writes at all.
		if other.event == sub.event || other.mapping != nil {
			continue
		}
		for _, field := range other.fields {
			if strings.EqualFold(sub.target, field.Name) {
				pass.Report(analysis.Diagnostic{
					Pos: sub.mapping.Pos(), End: sub.mapping.End(), Category: code, URL: "#" + code,
					Message: fmt.Sprintf("%s: AutoMap from %s may overwrite the explicit mapping of %s", code, other.event, sub.target),
				})
				return
			}
		}
	}
}
