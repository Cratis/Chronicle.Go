// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"
	"sync"

	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/readmodels"
	"google.golang.org/grpc/metadata"
)

type definitionPassKey struct {
	store    StoreName
	revision uint64
}

type definitionPass struct {
	full    bool
	callers int
}

// definitionPasses keeps overlapping namespace passes on the same mode for
// each definition revision in a generation. The stage barriers then join the
// same RPCs, even if a late predecessor acknowledgement changes the fallback.
// Only active selections are kept; subsequent retries still consult outcomes.
type definitionPasses struct {
	mu           sync.Mutex
	active       map[definitionPassKey]definitionPass
	modelBatches map[definitionPassKey]map[readmodels.Identifier]bool
}

func (s *EventStore) joinDefinitionPass(g *generation, root *definitionRoot) (bool, func()) {
	passes := &g.definitionPasses
	key := definitionPassKey{s.name, root.definitionRevision}
	passes.mu.Lock()
	pass, active := passes.active[key]
	if !active {
		pass.full = s.cumulativeRegistration(g, root)
		if passes.active == nil {
			passes.active = make(map[definitionPassKey]definitionPass)
		}
	}
	pass.callers++
	passes.active[key] = pass
	passes.mu.Unlock()
	return pass.full, func() {
		passes.mu.Lock()
		defer passes.mu.Unlock()
		pass := passes.active[key]
		pass.callers--
		if pass.callers == 0 {
			delete(passes.active, key)
		} else {
			passes.active[key] = pass
		}
	}
}

func (s *EventStore) definitionStage(ctx context.Context, g *generation, root *definitionRoot, stage runtimeStage, full bool, run func(context.Context) error) error {
	return s.definitionStageWithKey(ctx, g, root, stage, definitionStageKey(s.name, root.definitionRevision, stage.name, full), run)
}

func (s *EventStore) definitionStageWithKey(ctx context.Context, g *generation, root *definitionRoot, stage runtimeStage, key string, run func(context.Context) error) error {
	policy := s.client.config.registrationRetry
	policy.MaxAttempts = 1
	barrier := g.registrations.For(key)
	pass := func(ctx context.Context) ([]ArtifactRegistration, error) {
		if stage.kind != runtimeConstraintKind && !s.definitionRevisionCurrent(root) {
			return nil, errDefinitionSuperseded
		}
		err := run(ctx)
		return []ArtifactRegistration{{Name: stage.name, Failure: err}}, err
	}
	if !s.runtimeStagePending(root, stage) {
		return barrier.Run(ctx, g.number, policy, retryRegistration, pass).Failure
	}
	outcome := barrier.RunShared(ctx, g.number, policy, retryRegistration, func(ctx context.Context) ([]ArtifactRegistration, error) {
		release, err := s.lockRuntimeDispatch(ctx)
		if err != nil {
			return nil, err
		}
		defer release()
		artifacts, err := pass(ctx)
		s.settleRuntimeDefinition(g, root, stage, err)
		return artifacts, err
	}, func(run func(context.Context)) error {
		return s.admitRuntimeDefinition(ctx, g, run)
	})
	return outcome.Failure
}

// Hold the lane until disposition is recorded. An overlapping cumulative batch
// may include the same entries; it must not dispatch before failure is handled.
func (s *EventStore) lockRuntimeDispatch(ctx context.Context) (func(), error) {
	s.client.mu.Lock()
	if s.definitions.runtimeDispatch == nil {
		s.definitions.runtimeDispatch = make(chan struct{}, 1)
	}
	lane := s.definitions.runtimeDispatch
	s.client.mu.Unlock()
	select {
	case lane <- struct{}{}:
		return func() { <-lane }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Caller authorization must finish before work is admitted: a token source may
// itself close the client. Transfer only outgoing metadata (not the caller's
// deadline, cancellation, or value callbacks) to the joined registration worker.
func (s *EventStore) admitRuntimeDefinition(ctx context.Context, g *generation, run func(context.Context)) error {
	md, err := registrationMetadata(ctx, g)
	if err != nil {
		return err
	}
	return s.client.startRegistrationFor(ctx, g, func(owned context.Context) {
		run(authorizedRegistrationContext(owned, md))
	})
}

func registrationMetadata(ctx context.Context, g *generation) (metadata.MD, error) {
	authorized, err := authorize(ctx, g.tokens)
	if err != nil {
		return nil, &faults.BeforeDispatch{Cause: err}
	}
	if err := ctx.Err(); err != nil {
		return nil, &faults.BeforeDispatch{Cause: err}
	}
	md, _ := metadata.FromOutgoingContext(authorized)
	return md, nil
}

func authorizedRegistrationContext(ctx context.Context, md metadata.MD) context.Context {
	return metadata.NewOutgoingContext(context.WithValue(ctx, runtimeAuthorizedKey{}, true), md)
}

type runtimeAuthorizedKey struct{}

func authorizeRegistrationDispatch(ctx context.Context, source TokenSource) (context.Context, error) {
	if ctx.Value(runtimeAuthorizedKey{}) != nil {
		return ctx, nil
	}
	return authorize(ctx, source)
}

func (s *EventStore) settleRuntimeDefinition(g *generation, root *definitionRoot, stage runtimeStage, err error) {
	if err == nil {
		if stage.name == "read-models" {
			stage.kind &= runtimeReducerKind // The projection has a separate apply acknowledgement.
		}
		s.acknowledgeRuntimeStage(root, stage)
		return
	}
	var notApplied *ProjectionRegistrationNotAppliedError
	if errors.As(err, &notApplied) {
		s.discardRuntimeStage(g, root, stage, &ProjectionRegistrationNotAppliedError{Reason: notApplied.Reason})
		return
	}
	var confirmed *confirmedRuntimeRefusal
	if errors.As(err, &confirmed) {
		s.refuseRuntimeStage(g, root, stage, err)
	}
}

// A polling or authorization RPC failure is not the definition's disposition.
type confirmedRuntimeRefusal struct{ error }

func (r *confirmedRuntimeRefusal) Unwrap() error { return r.error }

func (s *EventStore) cumulativeRegistration(g *generation, root *definitionRoot) bool {
	if root.previous == 0 {
		return true
	}
	// A fully acknowledged current pass is reused before predecessor outcomes are
	// consulted: a predecessor acknowledgement that lands late must not turn the
	// next reactor-only pass into a delta that resends both stages.
	for _, full := range []bool{true, false} {
		if s.currentPassAcknowledged(g, root, full) {
			return full
		}
	}
	for _, stage := range []string{"read-models", "projections"} {
		acknowledged := false
		for _, full := range []bool{false, true} {
			previous := g.registrations.For(definitionStageKey(s.name, root.previous, stage, full)).Snapshot()
			acknowledged = acknowledged || previous.IsSuccess()
			current := g.registrations.For(definitionStageKey(s.name, root.definitionRevision, stage, full)).Snapshot()
			if current.HasRun && !current.IsSuccess() {
				return true
			}
		}
		if !acknowledged {
			return true
		}
	}
	return false
}

func (s *EventStore) currentPassAcknowledged(g *generation, root *definitionRoot, full bool) bool {
	for _, stage := range []string{"read-models", "projections"} {
		if !g.registrations.For(definitionStageKey(s.name, root.definitionRevision, stage, full)).Snapshot().IsSuccess() {
			return false
		}
	}
	return true
}
