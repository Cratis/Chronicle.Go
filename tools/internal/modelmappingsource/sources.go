// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package modelmappingsource

import (
	"go/ast"
	"go/types"
	"strconv"
	"strings"

	"github.com/cratis/chronicle.go/declarations"
	"github.com/cratis/chronicle.go/tools/internal/projectionfacts"
)

// Only direct subscriptions and tag references resolved via explicit bindings
// are known. An unknown option or reference may introduce another source.
type sources struct {
	autoMap    bool
	subscribed map[*types.Named][]projectionfacts.Field
	known      map[*types.Named][]projectionfacts.Field
	aliases    map[string]*types.Named
}

func directSources(facts projectionfacts.Index, options []ast.Expr) (sources, bool) {
	s := sources{
		autoMap:    true,
		subscribed: make(map[*types.Named][]projectionfacts.Field),
		known:      make(map[*types.Named][]projectionfacts.Field),
		aliases:    make(map[string]*types.Named),
	}
	for _, option := range options {
		call, _ := option.(*ast.CallExpr)
		switch projectionfacts.DirectFunction(facts.Info, call, projectionfacts.ProjectionsPath) {
		case "AutoMap":
			s.autoMap = true
		case "NoAutoMap":
			s.autoMap = false
		case "FromEvent":
			if len(call.Args) != 1 || !s.addEvent(facts, call.Args[0], "") {
				return sources{}, false
			}
		case "BindEvent":
			alias, ok := aliasLiteral(call.Args[0])
			if !ok || !s.addEvent(facts, call.Args[1], alias) {
				return sources{}, false
			}
		default:
			return sources{}, false
		}
	}
	return s, true
}

func aliasLiteral(expr ast.Expr) (string, bool) {
	lit, ok := expr.(*ast.BasicLit)
	if !ok {
		return "", false
	}
	name, err := strconv.Unquote(lit.Value)
	return name, err == nil && projectionfacts.SimpleName.MatchString(name)
}

func (s sources) addEvent(facts projectionfacts.Index, expr ast.Expr, alias string) bool {
	typ, ok := types.Unalias(facts.DirectDefinitionType(expr, projectionfacts.EventPackage, "RegisterEvent")).(*types.Named)
	if !ok {
		return false
	}
	fields := projectionfacts.FlatFields(typ, projectionfacts.PlainScalar, false)
	if fields == nil {
		return false
	}
	s.known[typ] = fields
	if alias == "" {
		s.subscribed[typ] = fields
		return true
	}
	if s.aliases[alias] != nil {
		return false
	}
	s.aliases[alias] = typ
	return true
}

func (s sources) addTaggedSubscriptions(directives []declarations.Directive) bool {
	for _, directive := range directives {
		switch directive.Name {
		case "set", "context", "value", "add", "subtract", "increment", "decrement", "count", "clear":
			typ := s.resolve(directive.Args[0].Value)
			if typ == nil {
				return false
			}
			s.subscribed[typ] = s.known[typ]
		case "key", "not-projected", "no-auto", "index", "subject", "pii", "compliance-details", "encrypted":
		default:
			return false
		}
	}
	return true
}

func (s sources) resolve(ref declarations.Value) *types.Named {
	if ref.Kind == declarations.Name {
		if alias, ok := strings.CutPrefix(ref.Text, "@"); ok {
			return s.aliases[alias]
		}
	}
	var match *types.Named
	for typ := range s.known {
		obj := typ.Obj()
		if ref.Kind == declarations.Name && ref.Text == obj.Name() ||
			ref.Kind == declarations.Call && ref.Text == "go" && ref.Args[0].Value.Text == obj.Pkg().Path()+"."+obj.Name() {
			if match != nil {
				return nil
			}
			match = typ
		}
	}
	return match
}
