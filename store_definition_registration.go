// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"sync"

	"github.com/cratis/chronicle.go/readmodels"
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

func (s *EventStore) definitionStage(ctx context.Context, g *generation, root *definitionRoot, stage string, full bool, run func(context.Context) error) error {
	return s.definitionStageWithKey(ctx, g, root, stage, definitionStageKey(s.name, root.definitionRevision, stage, full), run)
}

func (s *EventStore) definitionStageWithKey(ctx context.Context, g *generation, root *definitionRoot, stage, key string, run func(context.Context) error) error {
	policy := s.client.config.registrationRetry
	policy.MaxAttempts = 1
	outcome := g.registrations.For(key).Run(ctx, g.number, policy, retryRegistration, func(ctx context.Context) ([]ArtifactRegistration, error) {
		if !s.definitionRevisionCurrent(root) {
			return nil, errDefinitionSuperseded
		}
		err := run(ctx)
		return []ArtifactRegistration{{Name: stage, Failure: err}}, err
	})
	return outcome.Failure
}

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
