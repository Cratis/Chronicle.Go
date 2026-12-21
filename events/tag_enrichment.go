// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package events

import (
	"context"
	"slices"

	"github.com/cratis/chronicle.go/metadata"
)

// EventTagContext describes an outgoing event. Event is borrowed and read-only.
type EventTagContext struct {
	EventStore metadata.StoreName
	Sequence   SequenceID
	Source     SourceID
	EventType  TypeRef
	Event      any
	// ExistingTags is a private copy of deduplicated explicit tags, per-entry
	// before per-call. It excludes ambient tags and outputs from enrichers.
	ExistingTags []NamedTag
}

// EventTagEnricher supplies named tags for an outgoing event. The SDK calls it
// synchronously, possibly on concurrent appends, with the selected audit metadata
// in ctx. An error rejects preparation without exposing the callback's error.
type EventTagEnricher func(ctx context.Context, event EventTagContext) ([]NamedTag, error)

type ambientTagsKey struct{}

// WithAmbientTags derives a context that adds named tags to appends. Nested
// scopes combine outer tags before inner tags, without modifying their parent.
// Tags named "audience" are applied as ambient tags only on the outbox.
func WithAmbientTags(ctx context.Context, tags ...NamedTag) context.Context {
	if len(tags) == 0 {
		return ctx
	}
	outer, _ := ctx.Value(ambientTagsKey{}).([]NamedTag)
	return context.WithValue(ctx, ambientTagsKey{}, slices.Concat(outer, tags))
}

// AmbientTags returns a copy of the tags carried by ctx, outer scopes first.
// It includes tags that might not apply to a particular event or sequence.
func AmbientTags(ctx context.Context) []NamedTag {
	tags, _ := ctx.Value(ambientTagsKey{}).([]NamedTag)
	return slices.Clone(tags)
}
