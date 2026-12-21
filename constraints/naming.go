// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package constraints

import (
	"fmt"

	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/serialization"
)

// Rebind returns a detached definition using the catalog's compiled property
// names. Paths are resolved by declared field identity, never by recasing text.
// This is a registry-composition hook; the catalog must contain the same events.
func (d Definition) Rebind(catalog *events.Catalog) (Definition, error) {
	resolve := func(old events.Descriptor) (events.Descriptor, error) {
		if catalog != nil {
			if event, ok := catalog.LookupRef(old.Ref()); ok && event.GoType() == old.GoType() {
				return event, nil
			}
		}
		return events.Descriptor{}, fmt.Errorf("%w: constraint event missing from catalog", faults.ErrInvalidConfiguration)
	}
	d.types, d.removers, d.fields = d.EventTypes(), d.RemovalTypes(), d.Fields()
	for _, descriptors := range [][]events.Descriptor{d.types, d.removers} {
		for i, old := range descriptors {
			var err error
			descriptors[i], err = resolve(old)
			if err != nil {
				return Definition{}, err
			}
		}
	}
	for i := range d.fields {
		fields := &d.fields[i]
		event, err := resolve(fields.Event)
		if err != nil {
			return Definition{}, err
		}
		if err := fields.rebind(event, d.kind); err != nil {
			return Definition{}, err
		}
		if d.kind == ClosesStreamConstraint && fields.Properties[0] != d.StreamIDPath() {
			return Definition{}, fmt.Errorf("%w: closing and reopening events must serialize the stream ID path identically", faults.ErrInvalidConfiguration)
		}
	}
	return d, nil
}

func (fields *EventFields) rebind(event events.Descriptor, kind Type) error {
	for i, path := range fields.Properties {
		rebound, err := serialization.RebindPath(path, fields.Event.Fields(), event.Fields())
		if err != nil {
			return err
		}
		if kind == Unique && isBinaryField(event, rebound) {
			return fmt.Errorf("%w: binary unique property %q is not supported", faults.ErrUnsupported, rebound)
		}
		fields.Properties[i] = rebound
	}
	fields.Event = event
	return nil
}

func isBinaryField(event events.Descriptor, path string) bool {
	field, ok := serialization.FieldAtWithCapability(event.Fields(), path, serialization.Field.ContainsBinary)
	return ok && field.ContainsBinary()
}
