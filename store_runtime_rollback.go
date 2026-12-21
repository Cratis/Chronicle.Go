// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"
	"slices"

	"github.com/cratis/chronicle.go/constraints"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/internal/wire"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/reactors"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/cratis/chronicle.go/reducers"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type runtimeKind uint8

const (
	runtimeProjectionKind runtimeKind = 1 << iota
	runtimeReducerKind
	runtimeConstraintKind
	runtimeReactorKind
)

// A pending entry is also the publisher's receipt. Removing it from the ledger
// leaves the result with its waiter, without retaining receipts for canceled callers.
type runtimeAddition struct {
	kind     runtimeKind
	id       string
	model    readmodels.Identifier
	revision uint64
	refusal  *RegistrationOutcome
	unknown  *ProjectionRegistrationNotAppliedError
	ready    chan struct{} // Closes on the first known or indeterminate disposition.
	client   *Client
}

func (s *EventStore) runtimeRefusal(entry *runtimeAddition) *RegistrationOutcome {
	s.client.mu.Lock()
	defer s.client.mu.Unlock()
	return entry.refusal
}

func permanentRegistrationRefusal(err error) bool {
	var before *faults.BeforeDispatch
	switch {
	case err == nil, errors.Is(err, ErrDestructiveRegistrationUnknown):
		return false
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded), errors.As(err, &before):
		return false
	}
	var envelope *wire.EnvelopeError
	if errors.As(err, &envelope) {
		return true
	}
	switch status.Code(err) {
	case codes.InvalidArgument, codes.FailedPrecondition, codes.AlreadyExists, codes.PermissionDenied, codes.OutOfRange, codes.Unimplemented:
		return true
	default:
		return false
	}
}

type runtimeStage struct {
	name string
	kind runtimeKind
	// Reactor opens and projection deltas cover one ID. Definition batches
	// of other stages cover all included entries of their kind.
	id string
}

func (stage runtimeStage) includes(root *definitionRoot, entry *runtimeAddition) bool {
	return entry.revision <= root.revision && entry.kind&stage.kind != 0 && (stage.id == "" || stage.id == entry.id)
}

// A later refused submission cannot disprove application by an earlier batch.
func (stage runtimeStage) canRollBack(root *definitionRoot, entry *runtimeAddition) bool {
	return stage.includes(root, entry) && entry.unknown == nil
}

func (s *EventStore) runtimeStagePending(root *definitionRoot, stage runtimeStage) bool {
	s.client.mu.Lock()
	defer s.client.mu.Unlock()
	return s.runtimeStagePendingLocked(root, stage)
}

func (s *EventStore) runtimeStagePendingLocked(root *definitionRoot, stage runtimeStage) bool {
	return slices.ContainsFunc(s.definitions.pending, func(entry *runtimeAddition) bool { return stage.includes(root, entry) })
}

func (s *EventStore) acknowledgeRuntimeStage(root *definitionRoot, stage runtimeStage) {
	s.client.mu.Lock()
	defer s.client.mu.Unlock()
	d := s.definitions
	d.pending = slices.DeleteFunc(d.pending, func(entry *runtimeAddition) bool {
		if !stage.includes(root, entry) {
			return false
		}
		if entry.unknown == nil {
			close(entry.ready)
		}
		entry.unknown = nil
		return true
	})
}

// The pinned inbox reports failure for the submission, not individual
// definitions. Retain its desired additions pending a positive acknowledgement.
func (s *EventStore) recordIndeterminateProjectionBatch(root *definitionRoot, stage runtimeStage, failure *ProjectionRegistrationNotAppliedError) {
	s.client.mu.Lock()
	defer s.client.mu.Unlock()
	for _, entry := range s.definitions.pending {
		if stage.includes(root, entry) {
			if entry.unknown == nil {
				close(entry.ready)
			}
			entry.unknown = &ProjectionRegistrationNotAppliedError{Reason: failure.Reason}
		}
	}
}

func (s *EventStore) refuseRuntimeStage(g *generation, root *definitionRoot, stage runtimeStage, err error) {
	if !permanentRegistrationRefusal(err) || !s.rollbackRuntimeWhenSettled(g, root, stage, err) {
		return
	}
	// Registration on the replacement root is independent of the refused caller.
	// The ordinary namespace barrier joins concurrent attempts at recovery.
	_ = s.client.startRegistration(g, func(ctx context.Context) { _, _ = s.register(ctx, g) })
}

func (s *EventStore) rollbackRuntimeWhenSettled(g *generation, attempted *definitionRoot, stage runtimeStage, cause error) bool {
	for {
		s.client.mu.Lock()
		if !s.definitions.flight {
			rolledBack := s.rollbackRuntimeStageLocked(g, attempted, stage, cause)
			s.client.mu.Unlock()
			return rolledBack
		}
		changed := s.definitions.changed
		s.client.mu.Unlock()
		select {
		case <-changed:
		case <-g.ctx.Done():
			return false
		}
	}
}

func (s *EventStore) rollbackRuntimeStageLocked(g *generation, attempted *definitionRoot, stage runtimeStage, cause error) bool {
	d := s.definitions
	// Never roll back an old failure once the attempted entries have already
	// been acknowledged/removed. The unknown-outcome latch is never cleared here.
	if d.destructiveUnknown {
		return false
	}
	removed, models := pendingRemovals(d.pending, attempted, stage)
	if len(removed) == 0 {
		return false
	}
	root, err := rollbackDefinitionRoot(d, removed, models)
	if err != nil {
		return false
	}
	readers, err := s.rollbackReaders(root)
	if err != nil {
		return false
	}
	outcome := &RegistrationOutcome{Generation: g.number, HasRun: true, Failure: cause, Artifacts: []ArtifactRegistration{{Name: stage.name, Failure: cause}}}
	d.pending = slices.DeleteFunc(d.pending, func(entry *runtimeAddition) bool {
		if !stage.canRollBack(attempted, entry) {
			return false
		}
		entry.refusal = outcome
		close(entry.ready)
		return true
	})
	for owner := range readers {
		owner.reactors.stopRemovedRuns(removed[runtimeReactorKind])
		owner.reducers.stopRemovedRuns(removed[runtimeReducerKind])
	}
	s.publishReadersLocked(root, readers)
	return true
}

// Dispatch is serialized. Entries published after the attempted root were not
// in the refused payload, even when their kind is covered by the same stage.
func pendingRemovals(pending []*runtimeAddition, attempted *definitionRoot, stage runtimeStage) (map[runtimeKind]map[string]bool, map[readmodels.Identifier]bool) {
	removed := make(map[runtimeKind]map[string]bool)
	models := make(map[readmodels.Identifier]bool)
	for _, entry := range pending {
		if !stage.canRollBack(attempted, entry) {
			continue
		}
		if removed[entry.kind] == nil {
			removed[entry.kind] = make(map[string]bool)
		}
		removed[entry.kind][entry.id] = true
		if entry.model != "" {
			models[entry.model] = true
		}
	}
	return removed, models
}

func (s *EventStore) rollbackReaders(root *definitionRoot) (map[*storeOwner]*readmodels.Service, error) {
	readers := make(map[*storeOwner]*readmodels.Service)
	for _, owner := range s.client.storeOwners {
		if owner.name != s.name {
			continue
		}
		service, err := (&EventStore{storeOwner: owner}).readersFor(root)
		if err != nil {
			return nil, err
		}
		readers[owner] = service
	}
	return readers, nil
}

func rollbackDefinitionRoot(d *definitionCoordinator, removed map[runtimeKind]map[string]bool, models map[readmodels.Identifier]bool) (*definitionRoot, error) {
	base := d.root
	snapshot := base.snapshot
	if len(models) != 0 {
		descriptors := withoutDefinitions(snapshot.models.Descriptors(), func(model readmodels.Descriptor) bool { return models[model.Identifier()] })
		var err error
		snapshot.models, err = readmodels.NewCatalog(descriptors...)
		if err != nil {
			return nil, err
		}
	}
	snapshot.projections = withoutDefinitions(snapshot.projections, func(p projections.Definition) bool { return removed[runtimeProjectionKind][p.Identifier()] })
	snapshot.constraints = withoutDefinitions(snapshot.constraints, func(c constraints.Definition) bool { return removed[runtimeConstraintKind][c.Name()] })
	snapshot.reactors = withoutDefinitions(snapshot.reactors, func(r *reactors.Plan) bool { return removed[runtimeReactorKind][string(r.Identifier())] })
	snapshot.reducers = withoutDefinitions(snapshot.reducers, func(r *reducers.Plan) bool { return removed[runtimeReducerKind][string(r.Identifier())] })
	root := base.next(snapshot, d.clock)
	if len(removed[runtimeProjectionKind]) != 0 {
		root.definitionRevision, root.previous, root.delta = root.revision, 0, projections.Definition{}
	}
	if len(removed[runtimeConstraintKind]) != 0 {
		root.constraintRevision = root.revision
		root.constraintRollback = root.revision
	}
	if len(removed[runtimeReducerKind]) != 0 {
		root.reducerRevision = root.revision
		root.reducerRollback = root.revision
		root.reducerModels = withoutDefinitions(base.reducerModels, func(model readmodels.Descriptor) bool { return models[model.Identifier()] })
	}
	return root, nil
}

func withoutDefinitions[T any](definitions []T, remove func(T) bool) []T {
	return slices.DeleteFunc(slices.Clone(definitions), remove)
}
