// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package constraints declares kernel append-time uniqueness and stream closure
// constraints and their violation diagnostics. Explicit definitions replace C#
// attribute discovery; enforcement belongs to the kernel.
package constraints

import "github.com/cratis/chronicle.go/events"

// Type preserves the kernel constraint kind, including unknown future values.
type Type int32

const (
	// Unknown is an unclassified violation.
	Unknown Type = iota
	// Unique is cross-source value uniqueness.
	Unique
	// UniqueEventType is event-type uniqueness within one source lifecycle.
	UniqueEventType
	// Schema is an event schema violation.
	Schema
	// StreamClosed rejects an append into a completed stream.
	StreamClosed
	// ClosesStreamConstraint is an event-driven closure declaration and the
	// violation kind for a closing or reopening event with an invalid scope.
	ClosesStreamConstraint
)

const (
	// PropertyName is the kernel detail key for the offending property path.
	PropertyName = "PropertyName"
	// PropertyValue is the kernel detail key for the offending property's value.
	// Treat it as potentially sensitive; do not log violation details by default.
	PropertyValue = "PropertyValue"
	// ClosedBy is the declaration name, or empty for a manual closure.
	ClosedBy = "ClosedBy"
	// ClosedAtSequenceNumber is the kernel's closing position, as a string.
	ClosedAtSequenceNumber = "ClosedAtSequenceNumber"
)

// Violation contains the complete constraint rejection diagnostic.
type Violation struct {
	// EventTypeID identifies the rejected event.
	EventTypeID events.TypeID
	// SequenceNumber is the kernel-supplied position or sentinel.
	SequenceNumber events.SequenceNumber
	// Type identifies the constraint kind.
	Type Type
	// ConstraintName is the stable constraint identity, not its display message.
	ConstraintName string
	// Message is the kernel diagnostic, optionally resolved by a registered template.
	Message string
	// Details contains exact detail keys/values, owned by the result.
	Details map[string]string
}
