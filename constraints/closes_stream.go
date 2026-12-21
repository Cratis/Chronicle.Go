// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package constraints

import (
	"strings"

	"github.com/cratis/chronicle.go/events"
)

// ClosedStreamDimensions is the mask of dimensions matched by a closure.
type ClosedStreamDimensions uint32

const (
	// CloseByEventSourceID includes the source ID.
	CloseByEventSourceID ClosedStreamDimensions = 1 << iota
	// CloseByEventSourceType includes the source type.
	CloseByEventSourceType
	// CloseByEventStreamType includes the stream type.
	CloseByEventStreamType
	// CloseByEventStreamID includes the stream ID.
	CloseByEventStreamID
)

// ClosesStream declares the events that close a stream under a named owner.
// By default it matches the source ID, stream type and stream ID of the append.
// Selecting any PerEvent dimension replaces that default with the chosen mask.
// Registering the definition requires the kernel's closes-stream-constraints capability.
func ClosesStream(name string, types ...events.Descriptor) *Builder {
	b := &Builder{definition: Definition{name: name, kind: ClosesStreamConstraint}}
	b.definition.types = b.distinctTypes(nil, types)
	return b
}

// PerEventSourceID adds the source ID to a closes-stream definition's explicit mask.
// It is invalid on a uniqueness builder, where the source ID already identifies the owner.
func (b *Builder) PerEventSourceID() *Builder {
	if b.definition.kind != ClosesStreamConstraint {
		b.invalid("PerEventSourceID requires a closes-stream constraint")
		return b
	}
	return b.includeClosingDimension(CloseByEventSourceID)
}

func (b *Builder) includeClosingDimension(dimension ClosedStreamDimensions) *Builder {
	b.definition.mode |= UniqueMode(dimension)
	return b
}

// EventStreamIDFrom uses a serialized payload path instead of the append's
// stream ID. The path must exist on every closing and reopening event type.
// The last call wins. This always includes the stream ID dimension.
func (b *Builder) EventStreamIDFrom(path string) *Builder {
	if b.definition.kind != ClosesStreamConstraint || strings.TrimSpace(path) == "" {
		b.invalid("EventStreamIDFrom requires a closes-stream constraint and a nonblank path")
		return b
	}
	// Build binds the common path to each participating event's schema.
	b.definition.fields = []EventFields{{Properties: []string{path}}}
	return b
}

// ReopenedBy adds events that remove only this declaration's closure on the
// matching scope. Reopening does not override manual or other owners' closures.
// Calls are additive and duplicate types are ignored.
func (b *Builder) ReopenedBy(types ...events.Descriptor) *Builder {
	if b.definition.kind != ClosesStreamConstraint {
		b.invalid("ReopenedBy requires a closes-stream constraint")
		return b
	}
	b.definition.removers = b.distinctTypes(b.definition.removers, types)
	return b
}

// ClosingDimensions returns the effective mask, or zero for other kinds.
func (d Definition) ClosingDimensions() ClosedStreamDimensions {
	if d.kind != ClosesStreamConstraint {
		return 0
	}
	dimensions := ClosedStreamDimensions(d.mode)
	if dimensions == 0 {
		dimensions = CloseByEventSourceID | CloseByEventStreamType | CloseByEventStreamID
	}
	if d.StreamIDPath() != "" {
		dimensions |= CloseByEventStreamID
	}
	return dimensions
}

// StreamIDPath returns the shared serialized stream ID path. Empty means use
// the append's stream ID; the accessor returns empty for other constraint kinds.
func (d Definition) StreamIDPath() string {
	if d.kind == ClosesStreamConstraint && len(d.fields) > 0 {
		return d.fields[0].Properties[0]
	}
	return ""
}
