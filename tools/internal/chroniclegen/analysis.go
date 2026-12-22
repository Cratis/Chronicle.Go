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
	"path/filepath"
	"slices"
	"strings"

	"github.com/cratis/chronicle.go/events"
	"golang.org/x/tools/go/packages"
)

type artifact struct {
	kind       artifactKind
	name       string
	pos        token.Pos
	id         string
	current    string
	generation uint64 // zero means no explicit option; generations are parsed at uint32 width
	model      string
	version    string
	factory    string
	receiver   string
	definition definitionFactoryMetadata
}

type analysis struct {
	pkg         *packages.Package
	handwritten []*ast.File
	artifacts   map[string]artifact
	issues      []diagnostic
}

func readArtifacts(pkg *packages.Package) *analysis {
	a := &analysis{pkg: pkg, artifacts: make(map[string]artifact)}
	for _, file := range pkg.Syntax {
		if filepath.Base(pkg.Fset.PositionFor(file.Package, false).Filename) == filename {
			continue
		}
		a.handwritten = append(a.handwritten, file)
		a.readFile(file)
	}
	return a
}

func analyzeArtifacts(pkg *packages.Package) ([]artifact, []diagnostic) {
	if pkg.TypesInfo == nil {
		return nil, nil // packages that failed to load are handled by the loader
	}
	a := readArtifacts(pkg)
	if len(a.artifacts) == 0 {
		return nil, a.issues
	}
	ordered := slices.SortedFunc(maps.Values(a.artifacts), func(a, b artifact) int {
		return cmp.Or(cmp.Compare(a.kind, b.kind), cmp.Compare(a.name, b.name))
	})
	a.validateArtifacts(ordered)
	a.checkAliases()
	a.checkManualCalls()
	a.planConstructors(ordered)
	return ordered, a.issues
}

func (a *analysis) report(pos token.Pos, code, message string) {
	a.issues = append(a.issues, diagnostic{a.pkg.Fset.PositionFor(pos, false), code, message})
}

func (a *analysis) readFile(file *ast.File) {
	typeMarkers, functionMarkers := typeDocs(file), functionDocs(file)
	constrained := buildConstrained(file)
	for _, group := range file.Comments {
		for _, comment := range group.List {
			if strings.HasPrefix(commentText(comment.Text), "chronicle:") {
				a.readMarker(comment, typeMarkers[group], functionMarkers[group], constrained)
			}
		}
	}
}

func (a *analysis) readMarker(comment *ast.Comment, spec *ast.TypeSpec, fn *ast.FuncDecl, constrained bool) {
	pos := comment.Pos()
	d, err := parseDirective(comment.Text)
	if err != nil {
		a.report(pos, "CHG001", err.Error())
		return
	}
	if constrained {
		message := "move the marked type to a file without a build constraint"
		if d.kind.isDefinitionFactory() {
			message = "move the marked function to a file without a build constraint"
		}
		a.report(pos, "CHG009", message)
		return
	}
	if d.kind.isDefinitionFactory() {
		a.readDefinitionFactory(d, fn, pos)
		return
	}
	if !a.isNamedStruct(spec) {
		a.report(pos, "CHG002", "attach the marker to the doc comment of a package-level, named non-generic struct type")
		return
	}
	name := spec.Name.Name
	if _, exists := a.artifacts[name]; exists {
		a.report(pos, "CHG003", fmt.Sprintf("%s already has a Chronicle kind marker", name))
		return
	}
	a.artifacts[name] = artifact{
		kind: d.kind, name: name, pos: pos, id: d.opts["id"], current: d.opts["current"],
		generation: a.generation(d, pos), model: d.opts["model"], version: d.opts["version"],
	}
}

func (a *analysis) isNamedStruct(spec *ast.TypeSpec) bool {
	if spec == nil || spec.Name.Name == "_" {
		return false
	}
	if spec.Assign.IsValid() || spec.TypeParams.NumFields() != 0 {
		return false
	}
	decl, ok := a.pkg.TypesInfo.Defs[spec.Name].(*types.TypeName)
	if !ok {
		return false
	}
	_, isStruct := decl.Type().Underlying().(*types.Struct)
	return isStruct
}

func (a *analysis) validateArtifacts(ordered []artifact) {
	ids := make(map[string]artifact)
	owners := make(map[string]artifact)
	projectionModels := make(map[string]artifact)
	constraintNames := make(map[string]artifact)
	migrationSources := make(map[events.TypeRef]artifact)
	// Report duplicates by source position, independently of rendering order.
	byPosition := slices.Clone(ordered)
	slices.SortFunc(byPosition, func(first, second artifact) int {
		aPos := a.pkg.Fset.PositionFor(first.pos, false)
		bPos := a.pkg.Fset.PositionFor(second.pos, false)
		return cmp.Or(cmp.Compare(aPos.Filename, bPos.Filename), cmp.Compare(aPos.Offset, bPos.Offset))
	})
	for _, declaration := range byPosition {
		a.checkExplicitID(ids, declaration)
		switch declaration.kind {
		case historicalEvent:
			a.checkCurrentEvent(declaration)
		case reducer:
			a.checkReducerModel(owners, declaration)
		case projectionFactory:
			a.checkProjectionModel(projectionModels, declaration)
		case constraintFactory:
			a.checkConstraintNames(constraintNames, declaration)
		case migrationFactory:
			a.checkMigrationEdge(migrationSources, declaration)
		}
	}
}

func (a *analysis) checkExplicitID(ids map[string]artifact, e artifact) {
	if e.id == "" {
		return
	}
	if first, exists := ids[e.id]; exists {
		a.report(e.pos, "CHG004", fmt.Sprintf("explicit ID %q already used by %s at %s", e.id, first.name, a.pkg.Fset.PositionFor(first.pos, false)))
		return
	}
	ids[e.id] = e
}

func (a *analysis) checkAliases() {
	for _, alias := range []string{sdkAlias, eventsAlias, readModelsAlias, reducersAlias, reactorsAlias} {
		if obj := a.pkg.Types.Scope().Lookup(alias); obj != nil {
			a.report(obj.Pos(), "CHG010", fmt.Sprintf("%s conflicts with a generated import alias", alias))
		}
	}
}
