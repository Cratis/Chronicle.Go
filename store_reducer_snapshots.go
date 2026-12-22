// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"

	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/eventprotection"
	"github.com/cratis/chronicle.go/metadata"
	"github.com/cratis/chronicle.go/readmodels"
)

func (s *EventStore) readReducerSnapshots(ctx context.Context, model readmodels.Descriptor, key readmodels.Key) ([]readmodels.Snapshot[json.RawMessage], error) {
	plan, err := s.reducerReadPlan(model)
	if err != nil {
		return nil, err
	}
	history, err := s.readReducerSource(ctx, plan, key)
	if err != nil {
		return nil, err
	}
	if err := s.validateReducerSnapshotContributions(ctx, history); err != nil {
		return nil, err
	}
	groups, err := groupReducerSnapshots(ctx, history)
	if err != nil {
		return nil, err
	}

	result := make([]readmodels.Snapshot[json.RawMessage], 0, len(groups))
	var state any
	for _, group := range groups {
		contributions := snapshotContributions(group)
		folded, err := s.reduceHistoryBatch(ctx, plan, group, state)
		if err != nil {
			return nil, err
		}
		// Own the state before the next group can mutate the pointer.
		instance, err := reducerReadInstance(model, folded)
		if err != nil {
			return nil, err
		}
		if !instance.Exists {
			instance.Value = json.RawMessage(`{}`)
		}
		state = folded.State
		first := group[0].Context
		result = append(result, readmodels.Snapshot[json.RawMessage]{
			Instance: instance.Value, Events: contributions, Occurred: first.Occurred, CorrelationID: first.CorrelationID, Removed: !instance.Exists,
		})
	}
	return result, nil
}

func (s *EventStore) validateReducerSnapshotContributions(ctx context.Context, history []events.Appended) error {
	// Passive Get consumes only released current content for protected
	// identities. Snapshots also expose raw originals, revisions and
	// alternate generations, whose release is not guaranteed (#4623).
	checked := make(map[events.TypeID]bool)
	descriptors := s.catalog.Descriptors()
	for _, event := range history {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !s.knownSnapshotRepresentations(event) {
			return fmt.Errorf("%w: unknown reducer snapshot contribution generation", ErrUnsupported)
		}
		id := event.Context.EventType.ID
		if checked[id] {
			continue
		}
		protected, err := eventprotection.IdentityProtected(descriptors, func(d events.Descriptor) bool { return d.Ref().ID == id })
		if err != nil {
			return err
		}
		if protected {
			return fmt.Errorf("%w: protected reducer snapshot contributions", ErrUnsupported)
		}
		checked[id] = true
	}
	return nil
}

func (s *EventStore) knownSnapshotRepresentations(event events.Appended) bool {
	ref := event.Context.EventType
	if _, ok := s.catalog.LookupRef(ref); !ok {
		return false
	}
	for generation := range event.GenerationalContent {
		ref.Generation = generation
		if _, ok := s.catalog.LookupRef(ref); !ok {
			return false
		}
	}
	for _, revision := range event.Revisions {
		ref.Generation = revision.Generation
		if _, ok := s.catalog.LookupRef(ref); !ok {
			return false
		}
	}
	return true
}

func groupReducerSnapshots(ctx context.Context, history []events.Appended) ([][]events.Appended, error) {
	// ReadSource has already sorted history by sequence number. Index groups
	// by first appearance without splitting correlations at intervening events.
	indices := make(map[metadata.CorrelationID]int)
	var groups [][]events.Appended
	for _, event := range history {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		correlation := event.Context.CorrelationID
		i, exists := indices[correlation]
		if !exists {
			i = len(groups)
			indices[correlation] = i
			groups = append(groups, nil)
		}
		groups[i] = append(groups[i], event)
	}
	return groups, nil
}

func snapshotContributions(group []events.Appended) []events.Appended {
	// The reducer callback gets the same context as a passive read. Keep the
	// reported context separate from any references the callback can mutate.
	contributions := slices.Clone(group)
	for i := range contributions {
		ec := &contributions[i].Context
		ec.Tags = slices.Clone(ec.Tags)
		ec.NamedTags = slices.Clone(ec.NamedTags)
		ec.Causation = slices.Clone(ec.Causation)
		for j := range ec.Causation {
			ec.Causation[j].Properties = maps.Clone(ec.Causation[j].Properties)
		}
		ec.CausedBy.OnBehalfOf = cloneSnapshotPointer(ec.CausedBy.OnBehalfOf)
		for actor := ec.CausedBy.OnBehalfOf; actor != nil; actor = actor.OnBehalfOf {
			actor.OnBehalfOf = cloneSnapshotPointer(actor.OnBehalfOf)
		}
		ec.Branch = cloneSnapshotPointer(ec.Branch)
		ec.CompensationFor = cloneSnapshotPointer(ec.CompensationFor)
	}
	return contributions
}

func cloneSnapshotPointer[T any](value *T) *T {
	if value == nil {
		return nil
	}
	return new(*value)
}
