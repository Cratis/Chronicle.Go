// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen

import (
	"errors"
	"fmt"
	"go/ast"
	"go/build/constraint"
	"go/token"
	"slices"
	"strings"
)

type artifactKind uint8

const (
	currentEvent artifactKind = iota
	historicalEvent
	readModel
	reducer
	reactor
	projectionFactory
	constraintFactory
	migrationFactory
)

func (k artifactKind) isEvent() bool {
	return k == currentEvent || k == historicalEvent
}

func (k artifactKind) needsConstructor() bool {
	return k == reducer || k == reactor || k.isDefinitionFactory()
}

func (k artifactKind) isDefinitionFactory() bool {
	return k == projectionFactory || k == constraintFactory || k == migrationFactory
}

type directive struct {
	kind artifactKind
	opts map[string]string
}

func parseDirective(text string) (directive, error) {
	if !strings.HasPrefix(text, "//") {
		return directive{}, errors.New("line comments are required for Chronicle markers")
	}
	words := strings.Fields(strings.TrimPrefix(commentText(text), "chronicle:"))
	if len(words) == 0 {
		return directive{}, fmt.Errorf("empty Chronicle marker")
	}
	kind, ok := markerKinds[words[0]]
	if !ok {
		return directive{}, fmt.Errorf("unknown Chronicle marker %q", words[0])
	}
	d := directive{kind: kind, opts: make(map[string]string)}
	for _, word := range words[1:] {
		if err := d.addOption(word); err != nil {
			return directive{}, fmt.Errorf("chronicle:%s: %w", words[0], err)
		}
	}
	return d, nil
}

var markerKinds = map[string]artifactKind{
	"event": currentEvent, "event-generation": historicalEvent, "readmodel": readModel,
	"reducer": reducer, "reactor": reactor,
	"projection": projectionFactory, "constraint": constraintFactory, "migration": migrationFactory,
}

func (d directive) addOption(word string) error {
	key, value, _ := strings.Cut(word, "=")
	if value == "" || !d.allows(key) {
		return fmt.Errorf("invalid option %q", word)
	}
	if _, ok := d.opts[key]; ok {
		return fmt.Errorf("duplicate option %q", key)
	}
	d.opts[key] = value
	return nil
}

var markerOptions = map[artifactKind][]string{
	currentEvent:      {"id", "generation"},
	historicalEvent:   {"id", "generation", "current"},
	readModel:         {"id", "generation"},
	reducer:           {"id", "model", "version"},
	reactor:           {"id"},
	projectionFactory: {"id", "model"},
	constraintFactory: {"names"},
	migrationFactory:  {"upgrade", "previous"},
}

func (d directive) allows(key string) bool {
	return slices.Contains(markerOptions[d.kind], key)
}

func commentText(text string) string {
	return strings.TrimSpace(strings.TrimPrefix(strings.TrimPrefix(text, "//"), "/*"))
}

// typeDocs associates only leading package-level type docs, never trailing,
// local or group-wide comments for a declaration with multiple types.
func typeDocs(file *ast.File) map[*ast.CommentGroup]*ast.TypeSpec {
	docs := make(map[*ast.CommentGroup]*ast.TypeSpec)
	for _, decl := range file.Decls {
		group, ok := decl.(*ast.GenDecl)
		if !ok || group.Tok != token.TYPE {
			continue
		}
		addTypeDocs(docs, group)
	}
	return docs
}

func addTypeDocs(docs map[*ast.CommentGroup]*ast.TypeSpec, group *ast.GenDecl) {
	for _, spec := range group.Specs {
		typ, ok := spec.(*ast.TypeSpec)
		if !ok {
			continue
		}
		if typ.Doc != nil {
			docs[typ.Doc] = typ
		}
		if len(group.Specs) == 1 && group.Doc != nil {
			docs[group.Doc] = typ
		}
	}
}

func buildConstrained(file *ast.File) bool {
	for _, group := range file.Comments {
		if group.Pos() >= file.Package {
			break
		}
		for _, comment := range group.List {
			if constraint.IsGoBuild(comment.Text) || constraint.IsPlusBuild(comment.Text) {
				return true
			}
		}
	}
	return false
}
