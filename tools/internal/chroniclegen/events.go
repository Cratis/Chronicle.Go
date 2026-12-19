// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen

import (
	"cmp"
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"maps"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/tools/go/packages"
)

type event struct {
	kind       eventKind
	name       string
	pos        token.Pos
	id         string
	current    string
	generation uint64 // zero means no explicit option; generations are parsed at uint32 width
}

type eventAnalysis struct {
	pkg    *packages.Package
	events map[string]event
	issues []diagnostic
}

func analyzeEvents(pkg *packages.Package) ([]event, []diagnostic) {
	if pkg.TypesInfo == nil {
		return nil, nil // packages that failed to load are handled by the loader
	}
	a := eventAnalysis{pkg: pkg, events: make(map[string]event)}
	for _, file := range pkg.Syntax {
		a.readFile(file)
	}
	if len(a.events) == 0 {
		return nil, a.issues
	}
	ordered := slices.SortedFunc(maps.Values(a.events), func(a, b event) int {
		return cmp.Or(cmp.Compare(a.kind, b.kind), cmp.Compare(a.name, b.name))
	})
	a.validateEvents(ordered)
	a.checkAliases()
	a.checkManualCalls()
	return ordered, a.issues
}

func (a *eventAnalysis) report(pos token.Pos, code, message string) {
	a.issues = append(a.issues, diagnostic{a.pkg.Fset.PositionFor(pos, false), code, message})
}

func (a *eventAnalysis) readFile(file *ast.File) {
	docs := typeDocs(file)
	constrained := buildConstrained(file)
	for _, group := range file.Comments {
		for _, comment := range group.List {
			if strings.HasPrefix(commentText(comment.Text), "chronicle:") {
				a.readMarker(comment, docs[group], constrained)
			}
		}
	}
}

func (a *eventAnalysis) readMarker(comment *ast.Comment, spec *ast.TypeSpec, constrained bool) {
	pos := comment.Pos()
	d, err := parseDirective(comment.Text)
	if err != nil {
		a.report(pos, "CHG001", err.Error())
		return
	}
	if constrained {
		a.report(pos, "CHG009", "move the marked type to a file without a build constraint")
		return
	}
	if !a.isNamedStruct(spec) {
		a.report(pos, "CHG002", "attach the marker to the doc comment of a package-level, named non-generic struct type")
		return
	}
	name := spec.Name.Name
	if _, exists := a.events[name]; exists {
		a.report(pos, "CHG003", fmt.Sprintf("%s already has a Chronicle kind marker", name))
		return
	}
	a.events[name] = event{
		kind: d.kind, name: name, pos: pos, id: d.opts["id"], current: d.opts["current"],
		generation: a.generation(d, pos),
	}
}

func (a *eventAnalysis) generation(d directive, pos token.Pos) uint64 {
	generation := d.opts["generation"]
	if generation == "" && d.kind == currentEvent {
		return 0
	}
	value, err := strconv.ParseUint(generation, 10, 32)
	if err != nil || value == 0 {
		a.report(pos, "CHG007", "generation must be a positive uint32")
	}
	return value
}

func (a *eventAnalysis) isNamedStruct(spec *ast.TypeSpec) bool {
	if spec == nil || spec.Assign.IsValid() || spec.TypeParams.NumFields() != 0 || spec.Name.Name == "_" {
		return false
	}
	decl, ok := a.pkg.TypesInfo.Defs[spec.Name].(*types.TypeName)
	if !ok {
		return false
	}
	_, isStruct := decl.Type().Underlying().(*types.Struct)
	return isStruct
}

func (a *eventAnalysis) validateEvents(ordered []event) {
	ids := make(map[string]event)
	// Report duplicates by source position, independently of rendering order.
	byPosition := slices.Clone(ordered)
	slices.SortFunc(byPosition, func(first, second event) int {
		aPos := a.pkg.Fset.PositionFor(first.pos, false)
		bPos := a.pkg.Fset.PositionFor(second.pos, false)
		return cmp.Or(cmp.Compare(aPos.Filename, bPos.Filename), cmp.Compare(aPos.Offset, bPos.Offset))
	})
	for _, e := range byPosition {
		a.checkExplicitID(ids, e)
		target, ok := a.events[e.current]
		if e.kind == historicalEvent && (!ok || target.kind != currentEvent) {
			a.report(e.pos, "CHG007", "current must name a marked event in the same package")
		}
	}
}

func (a *eventAnalysis) checkExplicitID(ids map[string]event, e event) {
	if e.id == "" {
		return
	}
	if first, exists := ids[e.id]; exists {
		a.report(e.pos, "CHG004", fmt.Sprintf("explicit ID %q already used by %s at %s", e.id, first.name, a.pkg.Fset.PositionFor(first.pos, false)))
		return
	}
	ids[e.id] = e
}

func (a *eventAnalysis) checkAliases() {
	for _, alias := range []string{sdkAlias, eventsAlias, "chroniclereadmodels", "chroniclereducers", "chroniclereactors"} {
		if obj := a.pkg.Types.Scope().Lookup(alias); obj != nil {
			a.report(obj.Pos(), "CHG010", fmt.Sprintf("%s conflicts with a generated import alias", alias))
		}
	}
}
