// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"

	seedcontracts "github.com/cratis/chronicle.go/contracts/seeding"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/seeding"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// runtimeSeedKernel reports, for every SeedEvents request, whether released was
// already set, so a test can prove the send waited for a paused registration pass.
func runtimeSeedKernel(released *atomic.Bool, sent chan bool) *seedKernel {
	return &seedKernel{send: func(_ context.Context, _ *seedcontracts.SeedEventsRequest) (*seedcontracts.CommandResult, error) {
		sent <- released.Load()
		return &seedcontracts.CommandResult{IsAuthorized: true}, nil
	}}
}

func prepareRuntimeSeedBatch(t *testing.T, store *EventStore, source string) *SeedBatch {
	t.Helper()
	batch, err := store.PrepareSeeds(seeding.Func(func(b *seeding.Builder) error {
		seeding.For(b, events.SourceID(source), ProjectionOpened{Name: "seed"})
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	return batch
}

func startRuntimeSeedBatch(ctx context.Context, batch *SeedBatch) <-chan error {
	done := make(chan error, 1)
	go func() { done <- batch.Register(ctx) }()
	return done
}

func TestRuntimeSeedBatchWaitsForPausedRuntimeReducerAndKeepsRoot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		kernel, _ := newRuntimeReducerKernel()
		var released atomic.Bool
		sent := make(chan bool, 1)
		kernel.seeding = runtimeSeedKernel(&released, sent)
		_, entered, release := pauseSecondModelRPC(kernel)
		_, ctx, store := runtimeReducerStore(t, runtimeReducerRegistry(t), kernel)
		added := startRuntimeReduction(ctx, store, runtimeReduction(t, runtimeReducerModel[runtimeReducedModel](t), "added"))
		awaitSignal(t, ctx, entered)
		batch := prepareRuntimeSeedBatch(t, store, "manual")
		seeded := startRuntimeSeedBatch(ctx, batch)
		synctest.Wait() // The batch must run up to its wait while the reducer RPC is paused.

		released.Store(true)
		close(release)
		result := receiveOpening(t, ctx, added)
		requireReducerRegistration(t, result.registration, result.err)
		root := store.definitionRoot()
		revision, definitionRevision := root.revision, root.definitionRevision
		if err := receiveOpening(t, ctx, seeded); err != nil {
			t.Fatal(err)
		}
		if !receiveOpening(t, ctx, sent) {
			t.Fatal("seeds were sent while the runtime pass was still paused")
		}
		if after := store.definitionRoot(); after != root || after.revision != revision || after.definitionRevision != definitionRevision {
			t.Fatal("seeding changed the definition root")
		}
	})
}

// The batch goroutine may join the refused pass or start after its rollback.
// Both orders must succeed, so the test forces neither; -count covers both.
func TestRuntimeSeedBatchOverlappingRefusedRuntimeReducerSendsAfterRollback(t *testing.T) {
	kernel, _ := newRuntimeReducerKernel()
	var released atomic.Bool
	sent := make(chan bool, 2)
	seeds := runtimeSeedKernel(&released, sent)
	kernel.seeding = seeds
	model := runtimeReducerModel[runtimeReducedModel](t)
	entered, release := pauseRefusedModelRPC(kernel, model.Identifier())
	defer release()
	_, ctx, store := runtimeReducerStore(t, runtimeReducerRegistry(t), kernel)
	before := store.definitionRoot().revision
	refused := startRuntimeReduction(ctx, store, runtimeReduction(t, model, "added"))
	awaitSignal(t, ctx, entered)
	seeded := startRuntimeSeedBatch(ctx, prepareRuntimeSeedBatch(t, store, "manual"))

	released.Store(true)
	release()
	result := receiveOpening(t, ctx, refused)
	requirePermanentRuntimeRefusal(t, result.registration.Published, result.registration.Outcome, result.err, "reducer-models", codes.FailedPrecondition)
	if err := receiveOpening(t, ctx, seeded); err != nil {
		t.Fatal("a refused addition must not fail an unrelated seed batch:", err)
	}
	requireRolledBackReducer(t, store, before+1, model.Identifier())
	if !receiveOpening(t, ctx, sent) || seeds.calls.Load() != 1 {
		t.Fatal("seeds were not sent once after release", seeds.calls.Load())
	}
	if err := prepareRuntimeSeedBatch(t, store, "after").Register(ctx); err != nil {
		t.Fatal(err)
	}
	if seeds.calls.Load() != 2 {
		t.Fatal("seeding after a rolled-back addition did not send", seeds.calls.Load())
	}
}

func TestRuntimeSeedBatchIsNotReplayedOnReconnect(t *testing.T) {
	requests := make(chan *seedcontracts.SeedEventsRequest, 8)
	seeds := &seedKernel{send: func(_ context.Context, request *seedcontracts.SeedEventsRequest) (*seedcontracts.CommandResult, error) {
		requests <- request
		return &seedcontracts.CommandResult{IsAuthorized: true}, nil
	}}
	registry := seedRegistry(t, func(b *seeding.Builder) error {
		seeding.For(b, "one", lifecycleEvent{Name: "startup"})
		return nil
	})
	kernel := &supervisedKernel{seeding: seeds}
	client, ctx := supervisionClient(t, kernel, WithRegistry(registry), seedPolicy())
	store, err := client.EventStore(ctx, "store")
	if err != nil {
		t.Fatal(err)
	}
	before, err := store.WaitForRegistration(ctx)
	if err != nil {
		t.Fatal(err)
	}
	startup := receiveSeed(t, ctx, requests)
	batch, err := store.PrepareSeeds(seeding.Func(func(b *seeding.Builder) error {
		seeding.For(b, "manual", lifecycleEvent{Name: "manual"})
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	if err = batch.Register(ctx); err != nil {
		t.Fatal(err)
	}
	manual := receiveSeed(t, ctx, requests)
	if proto.Equal(startup, manual) {
		t.Fatal("manual batch did not carry its own entries")
	}

	kernel.endStream <- status.Error(codes.Unavailable, "restart")
	replayed := receiveSeed(t, ctx, requests)
	after, err := store.WaitForRegistration(ctx)
	if err != nil || after.Generation <= before.Generation {
		t.Fatal(after, err)
	}
	if !proto.Equal(startup, replayed) {
		t.Fatal("reconnect did not replay exactly the frozen startup request", replayed)
	}
	for _, entry := range replayed.GlobalByEventSource {
		if entry.EventSourceId == "manual" {
			t.Fatal("reconnect re-sent the manual batch", replayed)
		}
	}
	if len(requests) != 0 {
		t.Fatal("reconnect sent more than the startup request", len(requests))
	}
	calls := seeds.calls.Load()
	if err = batch.Register(ctx); err != nil || seeds.calls.Load() != calls {
		t.Fatal("consumed batch sent again", err, seeds.calls.Load(), calls)
	}
}
