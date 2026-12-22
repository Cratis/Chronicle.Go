// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package events

import (
	"encoding/json"
	"fmt"
	"reflect"

	"github.com/cratis/chronicle.go/internal/eventprotection"
	"github.com/cratis/chronicle.go/internal/faults"
)

// Decode selects T's registered generation from the kernel's alternate content,
// or uses Content when no alternate is supplied (C#'s raw fallback). It does not
// execute migrations locally or relabel the persisted context. T must be a
// registered non-pointer event struct (except the built-in EventRedacted). Use a Client.Catalogs/EventStore catalog
// to retain the selected naming policy. An unrelated ID is ErrProtocol.
// A protected alternate requires release evidence from the SDK read; otherwise Decode returns ErrUnsupported.
func Decode[T any](catalog *Catalog, appended Appended) (T, error) {
	var result T
	if catalog == nil {
		return result, fmt.Errorf("%w: catalog required", faults.ErrInvalidConfiguration)
	}
	if reflect.TypeFor[T]() == reflect.TypeFor[EventRedacted]() {
		redacted, err := appended.Redaction()
		return any(redacted).(T), err
	}
	descriptor, ok := catalog.types[reflect.TypeFor[T]()]
	if !ok {
		return result, fmt.Errorf("%w: event type is not registered", faults.ErrInvalidConfiguration)
	}
	if descriptor.ref.ID != appended.Context.EventType.ID {
		return result, fmt.Errorf("%w: event identity mismatch", faults.ErrProtocol)
	}
	content, protectedAlternate, err := generationContent(catalog, descriptor, appended)
	if err != nil {
		return result, err
	}
	err = descriptor.Unmarshal(content, &result)
	if err != nil && protectedAlternate {
		return result, fmt.Errorf("%w: invalid event content", faults.ErrProtocol)
	}
	return result, err
}

func generationContent(catalog *Catalog, descriptor Descriptor, appended Appended) (json.RawMessage, bool, error) {
	if descriptor.ref.Generation == appended.Context.EventType.Generation {
		return appended.Content, false, nil
	}
	alternate, ok := appended.GenerationalContent[descriptor.ref.Generation]
	if !ok {
		return appended.Content, false, nil
	}
	protected, err := eventprotection.IdentityProtected(catalog.Descriptors(), func(d Descriptor) bool { return d.Ref().ID == descriptor.ref.ID })
	if err != nil {
		return nil, false, err
	}
	// Alternate bytes are not safe to decode without evidence of kernel release.
	if protected && !appended.GenerationRelease(descriptor.ref).Verified() {
		return nil, false, fmt.Errorf("%w: protected alternate-generation event content", faults.ErrUnsupported)
	}
	return alternate, protected, nil
}

// Decode selects the exact delivered generation's codec and returns a pointer to
// its Go event type. An unregistered generation fails explicitly rather than
// guessing the latest codec; use the generic Decode to request a known shape.
// The built-in EventRedacted marker is decoded without explicit registration.
func (a Appended) Decode(catalog *Catalog) (any, error) {
	if catalog == nil {
		return nil, fmt.Errorf("%w: catalog required", faults.ErrInvalidConfiguration)
	}
	if a.Context.EventType.ID == RedactedTypeID {
		redacted, err := a.Redaction()
		if err != nil {
			return nil, err
		}
		return &redacted, nil
	}
	descriptor, ok := catalog.LookupRef(a.Context.EventType)
	if !ok {
		return nil, fmt.Errorf("%w: delivered generation is not registered", faults.ErrInvalidConfiguration)
	}
	value := reflect.New(descriptor.GoType()).Interface()
	if err := descriptor.Unmarshal(a.Content, value); err != nil {
		return nil, err
	}
	return value, nil
}
