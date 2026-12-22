// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicletest_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/chronicletest"
	"github.com/cratis/chronicle.go/constraints"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"github.com/cratis/chronicle.go/observation"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/reactors"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/cratis/chronicle.go/reducers"
	"github.com/cratis/chronicle.go/seeding"
	"github.com/cratis/chronicle.go/transactions"
)

func TestInMemoryEventStoreAcceptsRegistryWithoutObserverDeliveryOrSeeds(t *testing.T) {
	registry := eventRegistry(t)
	var observerCalls atomic.Int32
	requireMemorySuccess(t, chronicle.RegisterReactorHandler(registry, "account-reactor", func(context.Context, AccountOpened) error {
		observerCalls.Add(1)
		return nil
	}))
	projected, err := chronicle.RegisterReadModel[memoryProjection](registry)
	requireMemorySuccess(t, err)
	opened, err := events.Define[AccountOpened]()
	requireMemorySuccess(t, err)
	requireMemorySuccess(t, registry.AddProjection(projections.ModelBound(projected, projections.FromEvent(opened))))
	requireMemorySuccess(t, chronicle.RegisterReadModelReactorHandlers(registry, "projection-reactor", projected, []reactors.ReadModelHandler{
		reactors.ReadModelOn(readmodels.Added, func(*memoryProjection) { observerCalls.Add(1) }),
	}))
	materialized, err := chronicle.RegisterReadModel[Account](registry)
	requireMemorySuccess(t, err)
	requireMemorySuccess(t, chronicle.RegisterReducerHandlers(registry, materialized, "account-reducer", []reducers.Handler{
		reducers.On(func(_ context.Context, event AccountOpened, _ *Account, _ events.Context) (*Account, error) {
			observerCalls.Add(1)
			return &Account{Name: event.Name}, nil
		}),
	}))
	seed := seeding.Func(func(b *seeding.Builder) error {
		seeding.For(b, "seed", AccountOpened{Name: "Seed"})
		return nil
	})
	requireMemorySuccess(t, chronicle.RegisterSeeder(registry, seed))
	store := chronicletest.NewInMemoryEventStore(t, chronicletest.Config{Registry: registry})
	log := store.Store.EventLog()
	assertMemoryEmpty(t, log)
	batch, err := store.Store.PrepareSeeds(seed)
	requireMemorySuccess(t, err)
	assertMemoryRefusal(t, batch.Register(t.Context()))
	assertMemoryEmpty(t, log)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	operation, err := log.AppendWithMetadata(ctx, "account", AccountOpened{Name: "Ada"})
	requireMemorySuccess(t, err)
	if result := operation.Result(); result.Err() != nil || result.Position == nil || *result.Position != 0 {
		t.Fatalf("append result: %+v", result)
	}
	_, err = operation.WaitForCompletion(ctx, store.Store.Observers(), observation.InfiniteTimeout)
	assertMemoryRefusal(t, err)
	projectionReader := readmodels.For(store.Store.ReadModels(), projected)
	_, err = projectionReader.Get(ctx, "account")
	assertMemoryRefusal(t, err)
	_, err = projectionReader.Watch(ctx)
	assertMemoryRefusal(t, err)
	_, err = readmodels.For(store.Store.ReadModels(), materialized).Get(ctx, "account")
	assertMemoryRefusal(t, err)
	assertMemoryRefusal(t, store.Store.Subscriptions().Subscribe(ctx, "external", "external-store", opened.Ref().ID))
	unit, owner, err := transactions.Begin(ctx, log)
	requireMemorySuccess(t, err)
	requireMemorySuccess(t, unit.Stage(ctx, []eventsequences.Entry{{Source: "one", Event: AccountOpened{}}, {Source: "two", Event: AccountOpened{}}}))
	_, err = owner.Commit(ctx)
	assertMemoryRefusal(t, err)
	assertMemoryAppend(t, log, AccountOpened{}, 1)
	_, err = store.Client.EventStore(ctx, "inline-store", chronicle.WithStoreRegistrationMode(chronicle.RegistrationInline))
	assertMemoryRefusal(t, err)
	requireMemorySuccess(t, store.Close())
	if calls := observerCalls.Load(); calls != 0 {
		t.Fatalf("observer handlers ran %d times", calls)
	}
}

type memoryProjection struct{ Name string }

func TestInMemoryEventStoreFoldsPassiveReducerAndRefusesWatch(t *testing.T) {
	registry := eventRegistry(t)
	model, err := chronicle.RegisterReadModel[Account](registry)
	requireMemorySuccess(t, err)
	requireMemorySuccess(t, chronicle.RegisterReducerHandlers(registry, model, "passive-account", []reducers.Handler{
		reducers.On(func(_ context.Context, event AccountOpened, current *Account, _ events.Context) (*Account, error) {
			if current == nil {
				return &Account{Name: event.Name}, nil
			}
			return &Account{Name: current.Name + event.Name}, nil
		}),
	}, reducers.Passive()))
	store := chronicletest.NewInMemoryEventStore(t, chronicletest.Config{Registry: registry})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	batch, err := store.Store.EventLog().AppendMany(ctx, "account", []any{AccountOpened{Name: "A"}, AccountOpened{Name: "da"}})
	requireMemorySuccess(t, err)
	requireMemorySuccess(t, batch.Err())
	reader := readmodels.For(store.Store.ReadModels(), model)
	instance, err := reader.Get(ctx, "account")
	requireMemorySuccess(t, err)
	if !instance.Exists || instance.Value.Name != "Ada" {
		t.Fatalf("passive instance: %+v", instance)
	}
	count := events.Count(2)
	collection, err := reader.GetAll(ctx, &count)
	requireMemorySuccess(t, err)
	if len(collection.Instances) != 1 || collection.Instances[0].Value.Name != "Ada" || collection.ProcessedEventsCount != count {
		t.Fatalf("passive collection: %+v", collection)
	}
	watch, err := reader.Watch(ctx)
	if watch != nil || !errors.Is(err, chronicle.ErrUnsupported) || ctx.Err() != nil {
		t.Fatalf("passive reducer watch: %v (context: %v)", err, ctx.Err())
	}
}

func TestInMemoryEventStoreFoldsMaterializedReducerOnlyForCountedCollections(t *testing.T) {
	registry := eventRegistry(t)
	model, err := chronicle.RegisterReadModel[Account](registry)
	requireMemorySuccess(t, err)
	requireMemorySuccess(t, chronicle.RegisterReducerHandlers(registry, model, "materialized-account", []reducers.Handler{
		reducers.On(func(_ context.Context, event AccountOpened, _ *Account, _ events.Context) (*Account, error) {
			return &Account{Name: event.Name}, nil
		}),
	}))
	store := chronicletest.NewInMemoryEventStore(t, chronicletest.Config{Registry: registry}).Store
	assertMemoryAppend(t, store.EventLog(), AccountOpened{Name: "Ada"}, 0)
	reader := readmodels.For(store.ReadModels(), model)
	_, err = reader.Get(t.Context(), "account")
	assertMemoryRefusal(t, err)
	_, err = reader.GetAll(t.Context(), nil)
	assertMemoryRefusal(t, err)
	count := events.Count(1)
	collection, err := reader.GetAll(t.Context(), &count)
	requireMemorySuccess(t, err)
	if len(collection.Instances) != 1 || collection.Instances[0].Value.Name != "Ada" {
		t.Fatalf("counted collection: %+v", collection)
	}
	watch, err := reader.Watch(t.Context())
	if watch != nil || !errors.Is(err, readmodels.ErrInterrupted) {
		t.Fatalf("materialized reducer watch: %v", err)
	}
}

func TestInMemoryEventStoreRefusesGovernedAppendsAtomically(t *testing.T) {
	registry := eventRegistry(t)
	opened, err := events.Define[AccountOpened]()
	requireMemorySuccess(t, err)
	closed, err := chronicle.RegisterEvent[AccountClosed](registry)
	requireMemorySuccess(t, err)
	renamed, err := chronicle.RegisterEvent[AccountRenamed](registry)
	requireMemorySuccess(t, err)
	marker, err := chronicle.RegisterEvent[auditMarker](registry)
	requireMemorySuccess(t, err)
	reopened, err := chronicle.RegisterEvent[memoryReopened](registry)
	requireMemorySuccess(t, err)
	for _, builder := range []*constraints.Builder{
		constraints.UniqueValues("name").On(opened.Descriptor(), "Name").RemovedWith(renamed.Descriptor()),
		constraints.UniqueEventTypes(closed.Descriptor()),
		constraints.ClosesStream("closing", marker.Descriptor()).ReopenedBy(reopened.Descriptor()),
	} {
		definition, err := builder.Build()
		requireMemorySuccess(t, err)
		requireMemorySuccess(t, registry.AddConstraint(definition))
	}
	_, err = chronicle.RegisterEvent[foldingFailure](registry)
	requireMemorySuccess(t, err)
	memory := chronicletest.NewInMemoryEventStore(t, chronicletest.Config{Registry: registry, Store: "primary"})
	other, err := memory.Client.EventStore(t.Context(), "other", chronicle.WithNamespace("second"))
	requireMemorySuccess(t, err)
	for _, tc := range []struct {
		name  string
		log   *eventsequences.Sequence
		event any
	}{
		{"unique value", memory.Store.EventLog(), AccountOpened{Name: "Ada"}},
		{"unique type", memory.Store.EventLog(), AccountClosed{}},
		{"removal", other.EventLog(), AccountRenamed{Name: "Grace"}},
		{"closing", other.EventLog(), auditMarker{}},
		{"reopening", other.EventLog(), memoryReopened{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			_, err := tc.log.Append(ctx, "account", tc.event)
			assertMemoryRefusal(t, err)
			assertMemoryEmpty(t, tc.log)
			_, err = tc.log.AppendMany(ctx, "account", []any{foldingFailure{}, tc.event})
			assertMemoryRefusal(t, err)
			assertMemoryEmpty(t, tc.log)
			unit, owner, err := transactions.Begin(ctx, tc.log)
			requireMemorySuccess(t, err)
			requireMemorySuccess(t, unit.Stage(ctx, []eventsequences.Entry{{Source: "account", Event: foldingFailure{}}, {Source: "second", Event: tc.event}}))
			_, err = owner.Commit(ctx)
			assertMemoryRefusal(t, err)
			assertMemoryEmpty(t, tc.log)
		})
	}
	assertMemoryAppend(t, other.EventLog(), foldingFailure{}, 0)
}

type memoryReopened struct{}

type memoryLegacyAccount struct{ Holder string }

func TestInMemoryEventStoreRefusesEventsWithSeveralGenerations(t *testing.T) {
	registry := chronicle.NewRegistry()
	current, err := chronicle.RegisterEvent[AccountOpened](registry, events.WithGeneration(2))
	requireMemorySuccess(t, err)
	_, err = chronicle.RegisterEventGeneration[memoryLegacyAccount](registry, current, 1)
	requireMemorySuccess(t, err)
	log := chronicletest.NewInMemoryEventStore(t, chronicletest.Config{Registry: registry}).Store.EventLog()
	for _, event := range []any{memoryLegacyAccount{Holder: "Ada"}, AccountOpened{Name: "Ada"}} {
		_, err = log.Append(t.Context(), "account", event)
		assertMemoryRefusal(t, err)
		_, err = log.AppendMany(t.Context(), "account", []any{event})
		assertMemoryRefusal(t, err)
	}
	assertMemoryEmpty(t, log)
}

func TestInMemoryEventStoreStampsAppendsWithTheCurrentTime(t *testing.T) {
	log := chronicletest.NewInMemoryEventStore(t, chronicletest.Config{Registry: eventRegistry(t)}).Store.EventLog()
	before := time.Now()
	assertMemoryAppend(t, log, AccountOpened{Name: "Ada"}, 0)
	batch, err := log.AppendMany(t.Context(), "account", []any{AccountOpened{Name: "Grace"}})
	requireMemorySuccess(t, err)
	requireMemorySuccess(t, batch.Err())
	after := time.Now()
	history, err := log.ReadSource(t.Context(), "account", eventsequences.SourceFilter{})
	requireMemorySuccess(t, err)
	if len(history) != 2 {
		t.Fatalf("history: %+v", history)
	}
	for _, event := range history {
		// Transport precision can be coarser than the local clock.
		if occurred := event.Context.Occurred; occurred.Before(before.Add(-time.Second)) || occurred.After(after.Add(time.Second)) {
			t.Errorf("event occurred at %v, want between %v and %v", occurred, before, after)
		}
	}
}

func TestInMemoryEventStoreRefusesConcurrencyScopesWithoutStoring(t *testing.T) {
	for _, tc := range []struct {
		name string
		want eventsequences.Expectation
	}{
		{"exact", eventsequences.Exact(0)},
		{"no matching event", eventsequences.NoMatchingEvent()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := chronicletest.NewInMemoryEventStore(t, chronicletest.Config{Registry: eventRegistry(t)})
			log := store.Store.EventLog()
			scope := eventsequences.WithScope(eventsequences.Scope{Expectation: tc.want})
			_, err := log.Append(t.Context(), "account", AccountOpened{}, scope)
			assertMemoryRefusal(t, err)
			assertMemoryEmpty(t, log)
			_, err = log.AppendMany(t.Context(), "account", []any{AccountOpened{}}, scope)
			assertMemoryRefusal(t, err)
			assertMemoryEmpty(t, log)
		})
	}
}

func TestInMemoryEventStoreIsolatesHandlesAndInstances(t *testing.T) {
	config := chronicletest.Config{Registry: eventRegistry(t), Store: "shared-name"}
	memory := chronicletest.NewInMemoryEventStore(t, config)
	otherInstance := chronicletest.NewInMemoryEventStore(t, config)
	otherNamespace, err := memory.Client.EventStore(t.Context(), config.Store, chronicle.WithNamespace("second"))
	requireMemorySuccess(t, err)
	otherSequence, err := memory.Store.EventSequence("second-sequence")
	requireMemorySuccess(t, err)
	otherStore, err := memory.Client.EventStore(t.Context(), "second-store")
	requireMemorySuccess(t, err)
	log := memory.Store.EventLog()
	assertMemoryAppend(t, log, AccountOpened{Name: "Ada"}, 0)
	assertMemoryAppend(t, log, AccountOpened{Name: "Grace"}, 1)
	for _, isolated := range []*eventsequences.Sequence{otherInstance.Store.EventLog(), otherNamespace.EventLog(), otherSequence, otherStore.EventLog()} {
		assertMemoryEmpty(t, isolated)
		assertMemoryAppend(t, isolated, AccountOpened{Name: "Other"}, 0)
	}
	history, err := log.ReadSource(t.Context(), "account", eventsequences.SourceFilter{})
	requireMemorySuccess(t, err)
	if len(history) != 2 {
		t.Fatalf("original history: %+v", history)
	}
	for i, name := range []string{"Ada", "Grace"} {
		var content AccountOpened
		requireMemorySuccess(t, json.Unmarshal(history[i].Content, &content))
		if content.Name != name {
			t.Fatalf("event %d: got %+v, want name %q", i, content, name)
		}
	}
}

func TestInMemoryEventStoreRefusesProtectedEvents(t *testing.T) {
	registry := eventRegistry(t)
	type protectedEvent struct {
		Value string `chronicle:"encrypted(scope=namespace)"`
	}
	_, err := chronicle.RegisterEvent[protectedEvent](registry)
	requireMemorySuccess(t, err)
	store, err := chronicletest.OpenInMemoryEventStore(t.Context(), chronicletest.Config{Registry: registry})
	if store != nil {
		t.Cleanup(func() { requireMemorySuccess(t, store.Close()) })
		t.Fatal("opened a store that would persist protected data without encryption")
	}
	assertMemoryRefusal(t, err)
}

func TestInMemoryEventStoreRefusesKernelConfiguration(t *testing.T) {
	for _, config := range []chronicletest.Config{{Engine: chronicletest.Kernel}, {ConnectionString: "chronicle://unused.invalid"}} {
		store, err := chronicletest.OpenInMemoryEventStore(t.Context(), config)
		if store != nil {
			t.Cleanup(func() { requireMemorySuccess(t, store.Close()) })
		}
		if store != nil || !errors.Is(err, chronicle.ErrInvalidConfiguration) {
			t.Fatalf("open with kernel configuration: %v", err)
		}
	}
}

func TestInMemoryEventStoreClosesConcurrently(t *testing.T) {
	memory := chronicletest.NewInMemoryEventStore(t, chronicletest.Config{Registry: eventRegistry(t)})
	log := memory.Store.EventLog()
	var workers sync.WaitGroup
	for range 8 {
		workers.Go(func() {
			if err := memory.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	workers.Wait()
	requireMemorySuccess(t, memory.Close())
	_, err := log.ReadSource(t.Context(), "account", eventsequences.SourceFilter{})
	if !errors.Is(err, chronicle.ErrClosed) {
		t.Fatalf("read after close: %v", err)
	}
}

func assertMemoryRefusal(t *testing.T, err error) {
	t.Helper()
	var unknown *eventsequences.OutcomeUnknownError
	if !errors.Is(err, chronicle.ErrUnsupported) || errors.As(err, &unknown) {
		t.Fatalf("expected explicit ErrUnsupported refusal, got %v", err)
	}
}

func assertMemoryEmpty(t *testing.T, log *eventsequences.Sequence) {
	t.Helper()
	history, err := log.ReadFrom(t.Context(), 0, eventsequences.FromFilter{})
	requireMemorySuccess(t, err)
	if len(history) != 0 {
		t.Fatalf("expected empty history, got %+v", history)
	}
}

func assertMemoryAppend(t *testing.T, log *eventsequences.Sequence, value any, want events.SequenceNumber) {
	t.Helper()
	result, err := log.Append(t.Context(), "account", value)
	requireMemorySuccess(t, err)
	if result.Err() != nil || result.Position == nil || *result.Position != want {
		t.Fatalf("append result: %+v, expected position %d", result, want)
	}
}

func requireMemorySuccess(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
