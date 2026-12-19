// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package observerruntime

import (
	"bytes"
	"fmt"
	"reflect"

	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/faults"
)

// DecodeContent applies C#'s generation selection, falling back to Content when
// no requested representation is supplied. The kernel releases protected values
// in every generation (Chronicle#4623). JSON null is never an event.
func DecodeContent(descriptor events.Descriptor, appended events.Appended) (events.Context, any, error) {
	return decodeContent(descriptor, appended, events.Compatibility)
}

func decodeContent(descriptor events.Descriptor, appended events.Appended, delivery events.GenerationDelivery) (events.Context, any, error) {
	ec := appended.Context
	data := bytes.TrimSpace(appended.Content)
	if len(data) == 0 || data[0] != '{' {
		return ec, nil, faults.ErrProtocol
	}
	ec, content := observerGenerationContent(descriptor, appended, delivery)
	data = bytes.TrimSpace(content)
	value := reflect.New(descriptor.GoType())
	if err := descriptor.Unmarshal(data, value.Interface()); err != nil {
		return ec, nil, fmt.Errorf("%w: invalid event content", faults.ErrProtocol)
	}
	return ec, value.Interface(), nil
}

func observerGenerationContent(descriptor events.Descriptor, appended events.Appended, delivery events.GenerationDelivery) (events.Context, []byte) {
	ec, content := appended.Context, appended.Content
	target := descriptor.Ref().Generation
	if target == ec.EventType.Generation || delivery == events.Pinned {
		return ec, content
	}
	if generational, ok := appended.GenerationalContent[target]; ok {
		content = generational
		ec.EventType.Generation = target
	}
	return ec, content
}
