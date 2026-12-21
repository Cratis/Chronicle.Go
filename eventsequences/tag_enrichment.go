// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package eventsequences

import (
	"context"
	"slices"

	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/kernelcapability"
	"github.com/cratis/chronicle.go/internal/preparation"
)

// Capability admission can register event types. On opted-in paths, complete
// local tag preparation first so an enricher failure cannot trigger admission.
func (s *Sequence) hasDynamicTags(ctx context.Context) bool {
	return len(s.outgoing.TagEnrichers) > 0 || len(events.AmbientTags(ctx)) > 0
}

func (s *Sequence) precheckAppend(ctx context.Context, need kernelcapability.Need, check bool) error {
	if !check {
		return nil
	}
	return kernelcapability.Precheck(ctx, s.conn, need)
}

type namedTagsSeen map[events.NamedTag]bool

func (seen namedTagsSeen) duplicate(tag events.NamedTag) bool {
	duplicate := seen[tag]
	seen[tag] = true
	return duplicate
}

type tagEnrichmentTarget struct {
	source events.SourceID
	value  any
	ref    events.TypeRef
	index  int
}

func (s *Sequence) resolveNamedTags(ctx context.Context, target tagEnrichmentTarget, explicit, ambient []events.NamedTag) ([]events.NamedTag, error) {
	if len(s.outgoing.TagEnrichers) > 0 && len(explicit) > 1 {
		explicit = slices.DeleteFunc(explicit, make(namedTagsSeen).duplicate)
	}
	// The prefix of the owned explicit slice is independent input for each provider.
	resolved := s.appendAmbientTags(explicit, ambient)
	for i, provider := range s.outgoing.TagEnrichers {
		input := events.EventTagContext{EventStore: s.store, Sequence: s.id, Source: target.source,
			EventType: target.ref, Event: target.value, ExistingTags: slices.Clone(explicit)}
		var tags []events.NamedTag
		err := preparation.Call(ctx, "tag-enrichment", i, target.index, func() error {
			var callErr error
			tags, callErr = provider(ctx, input)
			return callErr
		})
		if err != nil {
			return nil, err
		}
		resolved = append(resolved, tags...)
	}
	return resolved, nil
}

func (s *Sequence) appendAmbientTags(tags, ambient []events.NamedTag) []events.NamedTag {
	for _, tag := range ambient {
		if tag.Name != "audience" || s.id == events.Outbox {
			tags = append(tags, tag)
		}
	}
	return tags
}
