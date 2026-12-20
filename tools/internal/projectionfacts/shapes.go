// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package projectionfacts

import (
	"go/ast"
	"go/types"
	"reflect"
	"strconv"
	"strings"
)

// EventPackage and ModelPackage declare the typed projection handles.
const (
	EventPackage = "github.com/cratis/chronicle.go/events"
	ModelPackage = "github.com/cratis/chronicle.go/readmodels"
)

// Field is an unambiguous top-level field using the default serialization names.
// For these ASCII names all other built-in policies change only casing.
type Field struct {
	GoName, Name string
	Chronicle    string
	Type         types.Type
	Tagged       bool
	Excluded     bool
}

// FlatFields resolves the full property list of a simple named struct or
// returns nil if its shape or serialized names cannot be proven.
func FlatFields(t types.Type, admit func(types.Type) bool, allowExclusion bool) []Field {
	return flatFields(t, admit, allowExclusion, false)
}

// FlatModelFields resolves a scalar root's fields and their literal Chronicle tags.
func FlatModelFields(t types.Type) []Field {
	return flatFields(t, PlainScalar, false, true)
}

func flatFields(t types.Type, admit func(types.Type) bool, allowExclusion, allowModelTags bool) []Field {
	named, ok := types.Unalias(t).(*types.Named)
	if !ok || named.NumMethods() != 0 || named.TypeArgs().Len() != 0 {
		return nil
	}
	shape, ok := named.Underlying().(*types.Struct)
	if !ok {
		return nil
	}
	fields := make([]Field, 0, shape.NumFields())
	seen := make(map[string]bool, shape.NumFields())
	for i := range shape.NumFields() {
		field := shape.Field(i)
		if !field.Exported() || field.Embedded() || !admit(field.Type()) {
			return nil
		}
		wire, ok := wireField(field, shape.Tag(i), allowExclusion, allowModelTags)
		folded := strings.ToLower(wire.Name)
		if !ok || seen[folded] {
			return nil
		}
		seen[folded] = true
		fields = append(fields, wire)
	}
	return fields
}

func wireField(field *types.Var, raw string, allowExclusion, allowModelTags bool) (Field, bool) {
	wire := Field{GoName: field.Name(), Name: field.Name(), Type: field.Type()}
	tag := reflect.StructTag(raw)
	parts := make([]string, 0, 2)
	if name, present := tag.Lookup("json"); present {
		wire.Name, wire.Tagged = name, true
		parts = append(parts, "json:"+strconv.Quote(name))
	}
	if directives, present := tag.Lookup("chronicle"); present {
		wire.Excluded = allowExclusion && (directives == "no-auto" || directives == "not-projected")
		if wire.Excluded || allowModelTags {
			wire.Chronicle = directives
			parts = append(parts, "chronicle:"+strconv.Quote(directives))
		}
	}
	canonical := strings.Join(parts, " ")
	if len(parts) == 2 && raw == parts[1]+" "+parts[0] {
		canonical = raw
	}
	return wire, raw == canonical && SimpleName.MatchString(wire.Name)
}

// PathField resolves a proven direct Path descriptor against known fields.
func (m Index) PathField(expr ast.Expr, fields []Field) (Field, bool) {
	name := m.PathName(expr)
	for _, field := range fields {
		if field.Name == name && types.Identical(TypeArgument(m.Info.TypeOf(expr), 1), field.Type) {
			return field, true
		}
	}
	return Field{}, false
}
