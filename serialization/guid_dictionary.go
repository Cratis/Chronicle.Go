// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package serialization

import (
	"reflect"
	"slices"
	"strings"

	"github.com/cratis/chronicle.go/declarations"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/google/uuid"
)

// guidDictionaryKeyLength is the length of the canonical hyphenated (D) form,
// the only spelling System.Text.Json's Guid converter reads from a property name.
const guidDictionaryKeyLength = 36

var (
	guidKeyType        = reflect.TypeFor[uuid.UUID]()
	guidDictionaryType = reflect.TypeFor[map[uuid.UUID]string]()
)

// isGuidDictionary reports whether typ is a map keyed by google/uuid.UUID.
func isGuidDictionary(typ reflect.Type) bool {
	return typ.Kind() == reflect.Map && typ.Key() == guidKeyType
}

// A defined map type could intercept decoding; only the exact map (or a true alias) qualifies.
func checkGuidDictionary(typ reflect.Type) error {
	if typ != guidDictionaryType {
		return unsupported(typ, "UUID maps must be exactly map[uuid.UUID]string")
	}
	return nil
}

func validateReadModelGuidDictionaries(root *node, families []*node) error {
	seen := map[*node]bool{}
	refuseNested := func(n *node) error {
		if isGuidDictionary(n.typ) {
			return unsupported(n.typ, "UUID maps are only supported as direct read-model properties")
		}
		return nil
	}
	// Do not mark admitted fields visited: a recursive or family occurrence is still nested.
	for _, f := range root.fields {
		if f.value.typ == guidDictionaryType {
			if err := validateReadModelGuidField(f); err != nil {
				return err
			}
		} else if err := visitNodes(f.value, seen, refuseNested); err != nil {
			return err
		}
	}
	for _, family := range families {
		if err := visitNodes(family, seen, refuseNested); err != nil {
			return err
		}
	}
	return nil
}

func validateReadModelGuidField(f field) error {
	if len(f.index) != 1 || f.omitEmpty || f.omitZero || !declarations.Path(f.name) || strings.Contains(f.name, ".") {
		return unsupported(f.value.typ, "UUID maps require a direct, non-omitting read-model property")
	}
	if strings.EqualFold(f.name, "id") || f.name == "_id" || strings.EqualFold(f.goName, "id") {
		return unsupported(f.value.typ, "UUID maps cannot be read-model identities")
	}
	directives, err := declarations.Parse(declarations.V1, f.tag)
	if err != nil {
		return err
	}
	for _, directive := range directives {
		if protectionDirective(directive.Name) || directive.Name == "key" || directive.Name == "subject" || directive.Name == "index" {
			return unsupported(f.value.typ, "UUID map protection, identities and indexes are not supported")
		}
	}
	return nil
}

func validateReadModelGuidProtection(root *node, schema string) error {
	if !slices.ContainsFunc(root.fields, func(f field) bool { return f.value.typ == guidDictionaryType }) {
		return nil
	}
	protected, err := ProtectionRoots(schema)
	if err != nil {
		return err
	}
	for _, f := range root.fields {
		if f.value.typ == guidDictionaryType {
			if _, ok := protected[f.name]; ok {
				return unsupported(f.value.typ, "UUID map protection is not supported in read models")
			}
		}
	}
	return nil
}

// dictionaryKeyText returns the property name written for a map key. UUID keys
// use the lowercase RFC 4122 form; string keys are written unchanged.
func dictionaryKeyText(key reflect.Value) string {
	if key.Type() == guidKeyType {
		return key.Interface().(uuid.UUID).String()
	}
	return key.String()
}

// parseGuidDictionaryKeys parses every property name of a UUID dictionary of type
// typ, and returns nil for any other map type. A
// name that is not exactly 36 characters of canonical D form, or two names that
// resolve to the same UUID, is a payload-free protocol violation; no partial
// result is returned. Either hex case is accepted on read.
func parseGuidDictionaryKeys[V any](typ reflect.Type, items map[string]V) (map[string]uuid.UUID, error) {
	if !isGuidDictionary(typ) {
		return nil, nil
	}
	parsed := make(map[string]uuid.UUID, len(items))
	seen := make(map[uuid.UUID]struct{}, len(items))
	for name := range items {
		if len(name) != guidDictionaryKeyLength {
			return nil, faults.ErrProtocol
		}
		id, err := uuid.Parse(name)
		if err != nil {
			return nil, faults.ErrProtocol
		}
		if _, duplicate := seen[id]; duplicate {
			return nil, faults.ErrProtocol
		}
		seen[id] = struct{}{}
		parsed[name] = id
	}
	return parsed, nil
}

// dictionaryKey builds the typed map key for a decoded property name; guids is
// the result of parseGuidDictionaryKeys, nil for string-keyed maps.
func dictionaryKey(keyType reflect.Type, name string, guids map[string]uuid.UUID) reflect.Value {
	key := reflect.New(keyType).Elem()
	if guids != nil {
		key.Set(reflect.ValueOf(guids[name]))
	} else {
		key.SetString(name)
	}
	return key
}
