//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/cratis/chronicle.go/reducers"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type RuntimeReducedCount struct {
	ID    string `json:"id"`
	Count int    `json:"count"`
}

func TestKernelRuntimeReducerAdditionMaterializesAcrossReconnect(t *testing.T) {
	f := newKernelFixture(t)
	relay := runtimeReducerRelay(t, f.endpoint)
	registry := chronicle.NewRegistry()
	if _, err := chronicle.RegisterEvent[RuntimeItemCreated](registry); err != nil {
		t.Fatal(err)
	}
	original, err := chronicle.RegisterReadModel[RuntimeOriginal](registry)
	if err != nil {
		t.Fatal(err)
	}
	client := f.client(registry, chronicle.WithConnectionString("chronicle://"+relay.listener.Addr().String()))
	store, err := client.EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	if err = client.Ready(f.ctx); err != nil {
		t.Fatal(err)
	}
	model, generation := addKernelRuntimeReducer(t, f.ctx, store)

	source := uuid.NewString()
	appendAndRead := func(name string, count int) {
		t.Helper()
		appendSuccessfully(t, f.ctx, store, events.SourceID(source), RuntimeItemCreated{Name: name})
		awaitProjection(t, f.ctx, readmodels.For(store.ReadModels(), model), readmodels.Key(source), func(model RuntimeReducedCount) bool { return model.ID == source && model.Count == count })
		// The additive reducer-model request must not remove the pre-existing projection model.
		awaitProjection(t, f.ctx, readmodels.For(store.ReadModels(), original), readmodels.Key(source), func(model RuntimeOriginal) bool { return model.Name == name })
	}
	appendAndRead("after-add", 1)
	relay.cut()
	awaitRuntimeReducerReconnect(t, f.ctx, store, generation)
	appendAndRead("after-reconnect", 2)
}

func runtimeReducerRelay(t *testing.T, endpoint string) *cuttableRelay {
	t.Helper()
	uri, err := chronicle.ParseConnectionString(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	return newRelay(t, uri.Addresses()[0].String())
}

func addKernelRuntimeReducer(t *testing.T, ctx context.Context, store *chronicle.EventStore) (readmodels.Model[RuntimeReducedCount], uint64) {
	t.Helper()
	model, err := readmodels.Define[RuntimeReducedCount]()
	if err != nil {
		t.Fatal(err)
	}
	declaration, err := reducers.DefineHandlers(model, reducers.ID("runtime-reducer-"+uuid.NewString()), []reducers.Handler{reducers.On(countRuntimeItem)})
	if err != nil {
		t.Fatal(err)
	}
	result, err := store.RegisterReducer(ctx, declaration)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Published || !result.Outcome.IsSuccess() {
		t.Fatalf("runtime reducer registration: %+v", result)
	}
	return model, result.Outcome.Generation
}

func awaitRuntimeReducerReconnect(t *testing.T, ctx context.Context, store *chronicle.EventStore, generation uint64) {
	t.Helper()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		outcome, waitErr := store.WaitForRegistration(ctx)
		if waitErr == nil && reducerReplayReady(outcome, generation) {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
}

func reducerReplayReady(outcome chronicle.RegistrationOutcome, generation uint64) bool {
	return outcome.IsSuccess() && outcome.Generation > generation
}

func countRuntimeItem(_ context.Context, _ RuntimeItemCreated, current *RuntimeReducedCount, event events.Context) (*RuntimeReducedCount, error) {
	if current == nil {
		return &RuntimeReducedCount{ID: string(event.SourceID), Count: 1}, nil
	}
	return &RuntimeReducedCount{ID: string(event.SourceID), Count: current.Count + 1}, nil
}

func TestKernelRuntimeReducerContainerRefusalDoesNotBlockStore(t *testing.T) {
	f := newKernelFixture(t)
	seed := f.client(integrationRegistry[RuntimeItemCreated](t))
	seedStore, err := seed.EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := seedStore.RegisterReducer(f.ctx, kernelContainerWitness(t, "count-a")); err != nil || !result.Published {
		t.Fatal(result, err)
	}
	client := f.client(integrationRegistry[RuntimeItemCreated](t))
	store, err := client.EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	result, err := store.RegisterReducer(f.ctx, kernelContainerWitness(t, "count-b"))
	var refusal *chronicle.RegistrationError
	if result.Published || !errors.As(err, &refusal) || status.Code(err) != codes.FailedPrecondition {
		t.Fatal(result, err)
	}
	if _, found := store.ReadModels().Catalog().LookupIdentifier("container-witness"); found {
		t.Fatal("refused model retained")
	}
	appendSuccessfully(t, f.ctx, store, events.SourceID(uuid.NewString()), RuntimeItemCreated{Name: "after-refusal"})
	addKernelRuntimeReducer(t, f.ctx, store)
}

func kernelContainerWitness(t *testing.T, container string) reducers.Declaration {
	t.Helper()
	model, err := readmodels.Define[RuntimeReducedCount](readmodels.WithIdentifier("container-witness"), readmodels.WithContainerName(container))
	if err != nil {
		t.Fatal(err)
	}
	declaration, err := reducers.DefineHandlers(model, "container-witness", []reducers.Handler{reducers.On(countRuntimeItem)})
	if err != nil {
		t.Fatal(err)
	}
	return declaration
}
