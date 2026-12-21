// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen

import (
	"fmt"
	"go/ast"
	"go/token"
	"go/types"

	"github.com/cratis/fundamentals.go/dependencyinjection/bindingtypes"
)

func (a *analysis) planConstructors(ordered []artifact) {
	constructors, byFactory := a.artifactConstructors(ordered)
	if len(constructors) == 0 {
		return
	}
	fallback := byFactory[constructors[0]][0].pos
	policies, issues := bindingtypes.ReadDirectives(a.constructorPolicyFiles(ordered), a.pkg.TypesInfo)
	if a.reportConstructorErrors(issues, fallback) {
		return
	}
	plan := bindingtypes.Analyze([]*types.Package{a.pkg.Types}, bindingtypes.Config{
		EmitPackage: a.pkg.Types, Constructors: constructors, Policies: policies,
	})
	if a.reportConstructorErrors(plan.Diagnostics, fallback) {
		return
	}
	for _, binding := range plan.Bindings {
		for _, r := range byFactory[binding.Constructor] {
			a.bindConstructor(r, binding)
		}
	}
	for _, fn := range constructors {
		a.checkConstructorBindings(fn, byFactory[fn])
	}
}

func (a *analysis) checkConstructorBindings(fn *types.Func, artifacts []*artifact) {
	for _, r := range artifacts {
		if r.factory == "" {
			a.report(fn.Pos(), "CHG008", fmt.Sprintf("%s has no enabled constructor binding for %s; register it manually", fn.Name(), r.name))
		}
	}
}

func (a *analysis) artifactConstructors(ordered []artifact) ([]*types.Func, map[*types.Func][]*artifact) {
	var constructors []*types.Func
	byFactory := make(map[*types.Func][]*artifact)
	for i := range ordered {
		r := &ordered[i]
		if !r.kind.needsConstructor() {
			continue
		}
		fn := a.findConstructor(r)
		if fn == nil {
			continue
		}
		if len(byFactory[fn]) == 0 {
			constructors = append(constructors, fn)
		}
		byFactory[fn] = append(byFactory[fn], r)
	}
	return constructors, byFactory
}

func (a *analysis) constructorType(r artifact) string {
	if r.kind.isDefinitionFactory() {
		return localTypeName(r.definition.service, a.pkg.Types)
	}
	return r.name
}

func (a *analysis) findConstructor(r *artifact) *types.Func {
	typeName := a.constructorType(*r)
	if typeName == "" {
		a.report(r.pos, "CHG008", "the callback service must be a local named type or its pointer; register it manually")
		return nil
	}
	name := "New" + typeName
	obj := a.pkg.Types.Scope().Lookup(name)
	if fn, ok := obj.(*types.Func); ok {
		return fn
	}
	pos := r.pos
	if obj != nil {
		pos = obj.Pos()
	}
	a.report(pos, "CHG008", fmt.Sprintf("add a package-level constructor %s or register %s manually", name, r.name))
	return nil
}

func (a *analysis) bindConstructor(r *artifact, binding bindingtypes.Binding) {
	fn := binding.Constructor
	r.factory = fn.Name()
	if r.kind.isDefinitionFactory() {
		if !types.Identical(binding.Service, r.definition.service) {
			a.report(fn.Pos(), "CHG008", fmt.Sprintf("%s must return the exact service type accepted by %s, optionally with error", fn.Name(), r.name))
		}
		return
	}
	t := a.pkg.Types.Scope().Lookup(r.name).Type()
	switch {
	case types.Identical(binding.Service, t):
		r.receiver = r.name
	case types.Identical(binding.Service, types.NewPointer(t)):
		r.receiver = "*" + r.name
	default:
		a.report(fn.Pos(), "CHG008", fmt.Sprintf("%s must return %s or *%s, optionally with error", fn.Name(), r.name, r.name))
	}
}

// Only policies attached to constructor types used by markers (or their aliases)
// can affect the plan. Unrelated types' directives cannot block registration.
func (a *analysis) constructorPolicyFiles(ordered []artifact) []*ast.File {
	selected := make(map[string]bool)
	for _, r := range ordered {
		if r.kind.needsConstructor() {
			selected[a.constructorType(r)] = true
		}
	}
	files := make([]*ast.File, 0, len(a.pkg.Syntax))
	for _, file := range a.pkg.Syntax {
		filtered := *file
		filtered.Comments = a.constructorPolicyComments(file, selected)
		files = append(files, &filtered)
	}
	return files
}

func (a *analysis) constructorPolicyComments(file *ast.File, selected map[string]bool) []*ast.CommentGroup {
	docs := typeDocs(file)
	var comments []*ast.CommentGroup
	for _, group := range file.Comments {
		if a.hasConstructorPolicy(docs[group], selected) {
			comments = append(comments, group)
		}
	}
	return comments
}

func (a *analysis) hasConstructorPolicy(spec *ast.TypeSpec, selected map[string]bool) bool {
	if spec == nil {
		return false
	}
	obj := a.pkg.TypesInfo.Defs[spec.Name]
	if obj == nil {
		return false
	}
	name := localTypeName(obj.Type(), a.pkg.Types)
	return name != "" && selected[name]
}

func (a *analysis) reportConstructorErrors(issues []bindingtypes.Diagnostic, fallback token.Pos) bool {
	var failed bool
	for _, issue := range issues {
		if issue.Severity != bindingtypes.Error {
			continue
		}
		pos := issue.Pos
		if !pos.IsValid() {
			pos = fallback
		}
		a.report(pos, "CHG008", fmt.Sprintf("%s: %s", issue.Code, issue.Message))
		failed = true
	}
	return failed
}
