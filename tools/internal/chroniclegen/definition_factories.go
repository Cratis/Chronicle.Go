// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen

import (
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"strings"
)

type definitionFactoryMetadata struct {
	service  types.Type
	names    []string
	upgrade  string
	previous string
}

func functionDocs(file *ast.File) map[*ast.CommentGroup]*ast.FuncDecl {
	docs := make(map[*ast.CommentGroup]*ast.FuncDecl)
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if ok && fn.Doc != nil {
			docs[fn.Doc] = fn
		}
	}
	return docs
}

func (a *analysis) readDefinitionFactory(d directive, decl *ast.FuncDecl, pos token.Pos) {
	sig := a.definitionSignature(decl)
	if !matchesDefinitionCallback(d.kind, sig) {
		a.report(pos, "CHG002", "attach the marker to a package-level, non-generic function matching the SDK define callback")
		return
	}
	name := decl.Name.Name
	if _, exists := a.artifacts[name]; exists {
		a.report(pos, "CHG003", fmt.Sprintf("%s already has a Chronicle kind marker", name))
		return
	}
	a.artifacts[name] = artifact{
		kind: d.kind, name: name, pos: pos, id: d.opts["id"], model: d.opts["model"],
		definition: a.definitionMetadata(d, sig.Params().At(1).Type(), pos),
	}
}

func (a *analysis) definitionMetadata(d directive, service types.Type, pos token.Pos) definitionFactoryMetadata {
	metadata := definitionFactoryMetadata{service: service, upgrade: d.opts["upgrade"], previous: d.opts["previous"]}
	if d.kind == projectionFactory && d.opts["id"] == "" {
		a.report(pos, "CHG001", "projection requires id")
	}
	if d.kind == constraintFactory {
		metadata.names = strings.Split(d.opts["names"], ",")
		if !validConstraintNames(metadata.names) {
			a.report(pos, "CHG001", "constraint requires a comma-separated list of distinct, non-empty names")
		}
	}
	return metadata
}

func (a *analysis) definitionSignature(decl *ast.FuncDecl) *types.Signature {
	if decl == nil {
		return nil
	}
	if decl.Recv != nil || decl.Name.Name == "_" {
		return nil
	}
	if fn, ok := a.pkg.TypesInfo.Defs[decl.Name].(*types.Func); ok {
		return fn.Signature()
	}
	return nil
}

func matchesDefinitionCallback(kind artifactKind, sig *types.Signature) bool {
	if sig == nil || !validDefinitionParameters(sig) {
		return false
	}
	return validDefinitionResult(kind, sig.Results().At(0).Type())
}

func validDefinitionParameters(sig *types.Signature) bool {
	if sig.TypeParams().Len() != 0 || sig.Variadic() {
		return false
	}
	if sig.Params().Len() != 2 || sig.Results().Len() != 2 {
		return false
	}
	return isNamedType(sig.Params().At(0).Type(), "context", "Context") &&
		types.Identical(sig.Results().At(1).Type(), types.Universe.Lookup("error").Type())
}

func validDefinitionResult(kind artifactKind, result types.Type) bool {
	switch kind {
	case projectionFactory:
		return isNamedType(result, sdkPath+"/projections", "Declaration")
	case constraintFactory:
		slice, ok := types.Unalias(result).(*types.Slice)
		return ok && isNamedType(slice.Elem(), sdkPath+"/constraints", "Definition")
	case migrationFactory:
		return isNamedType(result, sdkPath+"/events", "MigrationDeclaration")
	default:
		return false
	}
}

func isNamedType(t types.Type, path, name string) bool {
	named, ok := types.Unalias(t).(*types.Named)
	return ok && named.Obj().Pkg() != nil && named.Obj().Pkg().Path() == path && named.Obj().Name() == name
}

func validConstraintNames(names []string) bool {
	seen := make(map[string]bool, len(names))
	for _, name := range names {
		if name == "" || seen[name] {
			return false
		}
		seen[name] = true
	}
	return true
}

func (a *analysis) checkMigrationEdge(r artifact) {
	upgrade, ok := a.artifacts[r.definition.upgrade]
	if !ok || !upgrade.kind.isEvent() {
		a.report(r.pos, "CHG007", "upgrade must name a marked event in the same package")
		return
	}
	previous := a.artifacts[r.definition.previous]
	if previous.kind != historicalEvent || previous.name == upgrade.name {
		a.report(r.pos, "CHG007", "previous must name a distinct marked historical event in the same package")
	}
}

func definitionRegistration(r artifact, registry, artifacts string) string {
	switch r.kind {
	case projectionFactory:
		return fmt.Sprintf("%s.RegisterProjectionFactory(%s, %q, %s.%s.Descriptor(), %s, %s)",
			sdkAlias, registry, r.id, artifacts, r.model, r.factory, r.name)
	case constraintFactory:
		names := make([]string, len(r.definition.names))
		for i, name := range r.definition.names {
			names[i] = fmt.Sprintf("%q", name)
		}
		return fmt.Sprintf("%s.RegisterConstraintFactory(%s, []string{%s}, %s, %s)",
			sdkAlias, registry, strings.Join(names, ", "), r.factory, r.name)
	case migrationFactory:
		return fmt.Sprintf("%s.RegisterEventMigrationFactory(%s, %s.%s.Descriptor(), %s.%s.Descriptor(), %s, %s)",
			sdkAlias, registry, artifacts, r.definition.upgrade, artifacts, r.definition.previous, r.factory, r.name)
	default:
		return ""
	}
}
