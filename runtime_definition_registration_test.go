// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	reactorcontracts "github.com/cratis/chronicle.go/contracts/observation/reactors"
	projectioncontracts "github.com/cratis/chronicle.go/contracts/projections"
	modelcontracts "github.com/cratis/chronicle.go/contracts/readmodels"
	"github.com/cratis/chronicle.go/readmodels"
)

func TestRuntimeReactorAfterLateAcknowledgementJoinsInFlightFullPass(t *testing.T) {
	registry, _ := projectionRegistry(t)
	kernel, entered, release, verifyCounts := runtimeFullPassKernel(t)
	client, ctx := supervisionClient(t, kernel, WithRegistry(registry), singleRegistrationAttempt())
	store, err := client.EventStore(ctx, "store")
	if err != nil {
		t.Fatal(err)
	}
	root, g := installUnacknowledgedProjectionRevision(t, store)
	done := make(chan RegistrationOutcome, 1)
	go func() { done <- store.registerDefinitionStages(ctx, g, root, true) }()
	awaitSignal(t, ctx, entered)
	for _, stage := range []string{"read-models", "projections"} {
		g.registrations.For(definitionStageKey(store.name, root.previous, stage, false)).Run(ctx, g.number, client.config.registrationRetry, retryRegistration, func(context.Context) ([]ArtifactRegistration, error) {
			return []ArtifactRegistration{{Name: stage}}, nil
		})
	}
	ensured := func() int {
		kernel.mu.Lock()
		defer kernel.mu.Unlock()
		return kernel.namespaceCounts[string(store.namespace)]
	}
	previous := ensured()
	attached := registerReactorDuringFullPass(t, ctx, store)
	// The reactor pass chooses its definition mode before ensuring the
	// namespace. Do not release the first pass until that selection is made.
	waitForNamespaceEnsure(t, ctx, ensured, previous)
	close(release)
	if outcome := receiveOpening(t, ctx, done); !outcome.IsSuccess() {
		t.Fatal(outcome)
	}
	awaitSignal(t, ctx, attached)
	verifyCounts()
}

func runtimeFullPassKernel(t *testing.T) (*supervisedKernel, <-chan struct{}, chan<- struct{}, func()) {
	t.Helper()
	kernel := runtimeKernel()
	kernel.reactors = &openingReactorServer{registered: make(chan *reactorcontracts.RegisterReactor, 16)}
	entered, release := make(chan struct{}), make(chan struct{})
	var mu sync.Mutex
	var modelCalls int
	var projectionCalls []bool
	kernel.readModels.(*readModelKernel).register = func(ctx context.Context, _ *modelcontracts.RegisterManyRequest) error {
		mu.Lock()
		modelCalls++
		count := modelCalls
		mu.Unlock()
		if count == 2 {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	kernel.projections.(*projectionKernel).register = func(_ context.Context, request *projectioncontracts.RegisterRequest) error {
		mu.Lock()
		defer mu.Unlock()
		projectionCalls = append(projectionCalls, request.FullSet)
		return nil
	}
	return kernel, entered, release, func() {
		t.Helper()
		mu.Lock()
		defer mu.Unlock()
		if modelCalls != 2 || !slices.Equal(projectionCalls, []bool{true, true}) {
			t.Fatalf("late acknowledgement resent definitions: %d read-model RPCs and FullSet flags %v; want 2 and [true true]", modelCalls, projectionCalls)
		}
	}
}

func installUnacknowledgedProjectionRevision(t *testing.T, store *EventStore) (*definitionRoot, *generation) {
	t.Helper()
	_, declaration := runtimeModel(t)
	delta, err := store.prepareProjectionAddition(declaration)
	if err != nil {
		t.Fatal(err)
	}
	base := store.definitionRoot()
	snapshot := base.snapshot
	snapshot.models, err = readmodels.NewCatalog(append(snapshot.models.Descriptors(), delta.Model())...)
	if err != nil {
		t.Fatal(err)
	}
	snapshot.projections = append(slices.Clone(snapshot.projections), delta)
	// Skip to a superseding revision whose predecessor has not yet
	// acknowledged either definition stage, causing a full pass.
	root := newDefinitionRoot(snapshot, store.definitions.clock, base.revision+2)
	root.previous, root.delta = base.revision+1, delta
	client := store.client
	client.mu.Lock()
	defer client.mu.Unlock()
	store.definitions.root = root
	return root, client.current
}

func registerReactorDuringFullPass(t *testing.T, ctx context.Context, store *EventStore) <-chan struct{} {
	t.Helper()
	reactor := runtimeReactor(t, "added")
	attached := make(chan struct{})
	go func() {
		defer close(attached)
		result, err := store.RegisterReactor(ctx, reactor)
		if err != nil {
			t.Error(err)
			return
		}
		if !result.Published || !result.Outcome.IsSuccess() {
			t.Error(result)
		}
	}()
	return attached
}

func waitForNamespaceEnsure(t *testing.T, ctx context.Context, ensured func() int, previous int) {
	t.Helper()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for ensured() == previous {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
}
