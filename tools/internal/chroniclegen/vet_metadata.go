// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen

import (
	"go/ast"
	"go/token"
	"go/types"
	"path/filepath"
	"strings"

	"golang.org/x/tools/go/packages"
)

// VetMetadata describes registrations that vet can reconstruct from markers.
type VetMetadata struct {
	Events, ReadModels []*types.Named
	ReactorFactories   []*types.Func
}

// ReadVetMetadata uses the generator's validation without rendering or writing.
func ReadVetMetadata(pkg *types.Package, info *types.Info, fset *token.FileSet, files []*ast.File) VetMetadata {
	declarations, issues := analyzeArtifacts(&packages.Package{Types: pkg, TypesInfo: info, Fset: fset, Syntax: files})
	if len(issues) != 0 {
		return VetMetadata{}
	}
	var metadata VetMetadata
	for _, d := range declarations {
		metadata.add(pkg.Scope(), d)
	}
	return metadata
}

func (m *VetMetadata) add(scope *types.Scope, d artifact) {
	if d.kind == reactor {
		if fn, ok := scope.Lookup(d.factory).(*types.Func); ok {
			m.ReactorFactories = append(m.ReactorFactories, fn)
		}
		return
	}
	if d.id != "" || d.generation != 0 {
		return // Mirror the analyzers' option-free registration subset.
	}
	switch d.kind {
	case currentEvent:
		m.Events = append(m.Events, scope.Lookup(d.name).Type().(*types.Named))
	case readModel:
		m.ReadModels = append(m.ReadModels, scope.Lookup(d.name).Type().(*types.Named))
	}
}

// IsRegistrationOutput identifies wrappers that vet reconstructs from markers.
func IsRegistrationOutput(fset *token.FileSet, file *ast.File) bool {
	if filepath.Base(fset.PositionFor(file.Package, false).Filename) != filename || !ast.IsGenerated(file) {
		return false
	}
	for _, comment := range file.Comments {
		if strings.TrimSpace(comment.List[0].Text) == header && comment.Pos() < file.Package {
			return true
		}
	}
	return false
}
