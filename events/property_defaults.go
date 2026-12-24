// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package events

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/serialization"
)

type propertyDefaultOption struct {
	property string
	value    any
}

type propertyDefault struct {
	property string
	pointer  string
	json     string
}

// WithPropertyDefault proposes a non-null default when property is added to an
// already registered generation. Enable chronicle.WithEventTypeGenerationValidation(true)
// on the client to register these defaults. They require Chronicle 19.269.0 or later;
// registration on an older or unknown kernel is refused.
//
// A default only applies to a property the kernel has not stored yet. The kernel
// ignores a default declared for a property that is already registered without one.
//
// Use dot-separated Go field names, including the embedding field for a promoted
// field (for example, Base.Name). If the parent is also new in the same registration,
// declare the default for the parent; the kernel ignores the nested default.
// Multiple properties can be declared, each once. Pass the exact field type,
// including a typed value for a named type and a non-nil pointer for a pointer
// field. Do not mutate value before registration returns. Defaults are transmitted
// as plaintext, so protected properties cannot use them.
func WithPropertyDefault(property string, value any) TypeOption {
	return func(c *typeConfig) {
		c.propertyDefaults = append(c.propertyDefaults, propertyDefaultOption{property, value})
	}
}

// PropertyDefaults returns the generation's default JSON texts keyed by schema
// pointer. The result is detached from the descriptor and nil when none are declared.
func (d Descriptor) PropertyDefaults() map[string]string {
	if len(d.propertyDefaults) == 0 {
		return nil
	}
	result := make(map[string]string, len(d.propertyDefaults))
	for _, declaration := range d.propertyDefaults {
		result[declaration.pointer] = declaration.json
	}
	return result
}

func (d Descriptor) compilePropertyDefaults(options []propertyDefaultOption) ([]propertyDefault, error) {
	var result []propertyDefault
	if len(options) == 0 {
		return nil, nil
	}
	seen := make(map[string]bool, len(options))
	for _, option := range options {
		field, pointer, err := d.defaultField(option.property)
		if err != nil {
			return nil, err
		}
		if seen[pointer] {
			return nil, d.propertyDefaultError(option.property, "declare only one default for this property")
		}
		seen[pointer] = true
		data, err := d.encodePropertyDefault(field, option)
		if err != nil {
			return nil, err
		}
		result = append(result, propertyDefault{option.property, pointer, data})
	}
	return result, nil
}

func (d Descriptor) encodePropertyDefault(field serialization.Field, option propertyDefaultOption) (string, error) {
	value := reflect.ValueOf(option.value)
	switch value.Kind() {
	case reflect.Invalid:
		return "", d.propertyDefaultError(option.property, "supply a non-null value")
	case reflect.Pointer, reflect.Map, reflect.Slice:
		if value.IsNil() {
			return "", d.propertyDefaultError(option.property, "supply a non-null value")
		}
	}
	data, err := field.Marshal(option.value)
	if err != nil {
		// Codec errors may contain user values. Never retain the cause.
		return "", d.propertyDefaultError(option.property, "supply a value encodable as "+field.Type.String())
	}
	if string(data) == "null" {
		return "", d.propertyDefaultError(option.property, "supply a non-null value")
	}
	return string(data), nil
}

func (d Descriptor) defaultField(property string) (serialization.Field, string, error) {
	field, names, ok := defaultPropertyPath(d.Fields(), property)
	if !ok {
		return serialization.Field{}, "", d.propertyDefaultError(property, "use dot-separated Go names of a serialized object field")
	}
	protected, err := serialization.PropertyPathProtection(d.Schema(), names)
	if err != nil {
		return serialization.Field{}, "", d.propertyDefaultError(property, "choose a property with an addressable schema declaration")
	}
	if protected {
		return serialization.Field{}, "", d.propertyDefaultError(property, "remove the default for this protected property")
	}
	var pointer strings.Builder
	for _, name := range names {
		pointer.WriteString("/properties/")
		pointer.WriteString(propertyPointerEscape.Replace(name))
	}
	return field, pointer.String(), nil
}

var propertyPointerEscape = strings.NewReplacer("~", "~0", "/", "~1")

func defaultPropertyPath(fields []serialization.Field, property string) (serialization.Field, []string, bool) {
	var names []string
	for remaining := property; remaining != ""; {
		field, rest := selectDefaultField(fields, remaining)
		if field.Type == nil {
			break
		}
		names = append(names, field.Name)
		if rest == "" {
			return field, names, true
		}
		if _, collection := field.Element(); collection {
			break
		}
		fields, remaining = field.Fields(), rest
	}
	return serialization.Field{}, nil, false
}

// Emitted fields can have a compound Go name when they are promoted through
// an embedded struct. Preserve that identity while walking wire object levels.
func selectDefaultField(fields []serialization.Field, path string) (serialization.Field, string) {
	for _, candidate := range serialization.EmittedRootFields(fields) {
		if candidate.Collection {
			continue
		}
		if path == candidate.GoField {
			return candidate, ""
		}
		if rest, match := strings.CutPrefix(path, candidate.GoField+"."); match && rest != "" {
			return candidate, rest
		}
	}
	return serialization.Field{}, ""
}

func (d Descriptor) rebindPropertyDefaults(before Descriptor) ([]propertyDefault, error) {
	var result []propertyDefault
	for _, declaration := range before.propertyDefaults {
		field, pointer, err := d.defaultField(declaration.property)
		if err != nil {
			return nil, err
		}
		original, _, _ := defaultPropertyPath(before.Fields(), declaration.property)
		data, err := original.RebindJSON([]byte(declaration.json), field)
		if err != nil {
			return nil, d.propertyDefaultError(declaration.property, "choose a default that can be encoded under the client naming policy")
		}
		result = append(result, propertyDefault{declaration.property, pointer, string(data)})
	}
	return result, nil
}

func (d Descriptor) propertyDefaultError(property, correction string) error {
	return fmt.Errorf("%w: event %q generation %d property %q: %s", faults.ErrInvalidConfiguration, d.ref.ID, d.ref.Generation, property, correction)
}
