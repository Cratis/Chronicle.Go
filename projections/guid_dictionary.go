// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package projections

import (
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/cratis/chronicle.go/serialization"
	"github.com/google/uuid"
)

var guidDictionaryType = reflect.TypeFor[map[uuid.UUID]string]()

func exactGuidDictionaryField(f serialization.Field) bool {
	return f.Type == guidDictionaryType
}

func guidDictionaryUnsupported(reason string) error {
	return fmt.Errorf("%w: UUID dictionary %s", faults.ErrUnsupported, reason)
}

// Keep UUID dictionary projections to whole-property writes on an ordinary root.
func validateGuidDictionaryGraph(d *definition, catalog *events.Catalog) error {
	fields := slices.DeleteFunc(d.model.Fields(), func(f serialization.Field) bool { return !exactGuidDictionaryField(f) })
	if len(fields) == 0 {
		return nil
	}
	if err := validateGuidDictionaryRoot(d); err != nil {
		return err
	}
	for _, from := range d.from {
		event, ok := catalog.LookupRef(from.event)
		if !ok {
			return invalid("UUID dictionary projection event is not registered")
		}
		if err := validateGuidDictionaryFrom(d, from, event, fields); err != nil {
			return err
		}
	}
	return nil
}

func validateGuidDictionaryRoot(d *definition) error {
	switch {
	case d.variant != nil, len(d.joins) != 0, len(d.children) != 0, len(d.nested) != 0:
		return guidDictionaryUnsupported("models do not support variants, joins or child mappings")
	case d.model.Sink().Type != readmodels.MongoDB:
		return guidDictionaryUnsupported("models require the MongoDB sink")
	case d.passive, d.subscribesAll, len(d.all) != 0, d.initialState != "{}":
		return guidDictionaryUnsupported("models require an ordinary materialized root projection")
	default:
		return nil
	}
}

func validateGuidDictionaryFrom(d *definition, from fromDefinition, event events.Descriptor, targets []serialization.Field) error {
	sources := event.Fields()
	for _, target := range targets {
		if err := validateGuidDictionaryMapping(d, from, event, sources, target); err != nil {
			return err
		}
	}
	return nil
}

func validateGuidDictionaryMapping(d *definition, from fromDefinition, event events.Descriptor, sources []serialization.Field, target serialization.Field) error {
	for _, w := range from.writes {
		if w.path != target.Path {
			continue
		}
		source, ok := serialization.FieldAt(sources, w.expression.text)
		if !ok {
			return guidDictionaryUnsupported("source must be a direct map[uuid.UUID]string property")
		}
		return validateGuidDictionarySource(event, source)
	}
	if d.noAuto || aggregateOnly(from.writes) || slices.Contains(d.exclusions, target.Path) {
		return nil
	}
	return validateGuidDictionaryAutoMap(event, sources, target.Name)
}

func validateGuidDictionaryAutoMap(event events.Descriptor, sources []serialization.Field, name string) error {
	for _, source := range serialization.EmittedRootFields(sources) {
		if !strings.EqualFold(source.Name, name) {
			continue
		}
		if source.Name != name {
			return guidDictionaryUnsupported("AutoMap requires identical property names")
		}
		if err := validateGuidDictionarySource(event, source); err != nil {
			return err
		}
	}
	return nil
}

func validateGuidDictionarySource(event events.Descriptor, source serialization.Field) error {
	if !exactGuidDictionaryField(source) || len(source.Index) != 1 || source.Name != source.Path || strings.Contains(source.Name, ".") {
		return guidDictionaryUnsupported("source must be a direct map[uuid.UUID]string property")
	}
	if guidDictionaryOmitted(event.GoType(), source.Index) {
		return guidDictionaryUnsupported("source cannot omit the map")
	}
	protected, err := serialization.ProtectionRoots(event.Schema())
	if err != nil {
		return err
	}
	if _, ok := protected[source.Name]; ok {
		return guidDictionaryUnsupported("source protection is not supported")
	}
	return nil
}

func guidDictionaryOmitted(typ reflect.Type, index []int) bool {
	for typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	_, options, _ := strings.Cut(typ.FieldByIndex(index).Tag.Get("json"), ",")
	for option := range strings.SplitSeq(options, ",") {
		if option == "omitempty" || option == "omitzero" {
			return true
		}
	}
	return false
}
