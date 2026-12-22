// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

//go:build integration

package integration_test

import (
	"context"
	"os"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/cratis/chronicle.go/reducers"
	"github.com/cratis/chronicle.go/serialization"
)

type SinkDefaultsReducedProfile struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Amount int    `json:"amount"`
}

type backendSinkReducer struct{}

func (backendSinkReducer) Create(event SinkDefaultsCreated, _ *SinkDefaultsReducedProfile, ec events.Context) *SinkDefaultsReducedProfile {
	return &SinkDefaultsReducedProfile{ID: string(ec.SourceID), Name: event.Name}
}

func (backendSinkReducer) Change(event SinkDefaultsAmountChanged, current *SinkDefaultsReducedProfile, ec events.Context) *SinkDefaultsReducedProfile {
	next := SinkDefaultsReducedProfile{ID: string(ec.SourceID)}
	if current != nil {
		next = *current
	}
	next.Amount = event.Amount
	return &next
}

func TestKernelMaterializesWithBackendSink(t *testing.T) {
	kind := readmodels.SinkType(os.Getenv("CHRONICLE_INTEGRATION_SINK"))
	switch kind {
	case "":
		t.Skip("set CHRONICLE_INTEGRATION_SINK to select a kernel backend")
	case readmodels.SQL, readmodels.InMemory:
	default:
		t.Fatalf("CHRONICLE_INTEGRATION_SINK = %q; want SQL or InMemory", kind)
	}
	f := newKernelFixture(t)
	r, projection := immediateProjectionRegistry(t)
	reduction, err := chronicle.RegisterReadModel[SinkDefaultsReducedProfile](r)
	if err != nil {
		t.Fatal(err)
	}
	if err := chronicle.RegisterReducer[backendSinkReducer](r, reduction, func() backendSinkReducer { return backendSinkReducer{} }, reducers.WithID("backend-sink-reducer"), reducers.WithVersion("1")); err != nil {
		t.Fatal(err)
	}
	client := f.client(r, chronicle.WithDefaultSinkType(kind), chronicle.WithNamingPolicy(serialization.CamelCase))
	store, err := client.EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.WaitForRegistration(f.ctx); err != nil {
		t.Fatal(err)
	}
	assertRegisteredSink(t, f, projection.Identifier(), kind)
	assertRegisteredSink(t, f, reduction.Identifier(), kind)
	projected := readmodels.For(store.ReadModels(), projection)
	reduced := readmodels.For(store.ReadModels(), reduction)
	watch, err := projected.Watch(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := watch.Close(); err != nil {
			t.Error(err)
		}
	}()
	appendSuccessfully(t, f.ctx, store, "first", SinkDefaultsCreated{Name: "one"})
	if got, err := watch.Recv(); err != nil || got.Key != "first" || !got.HasValue || got.Value != (SinkDefaultsProfile{ID: "first", Name: "one"}) {
		t.Fatalf("Watch = %+v, %v; want first projected instance", got, err)
	}
	appendSuccessfully(t, f.ctx, store, "first", SinkDefaultsAmountChanged{Amount: 42})
	first := SinkDefaultsProfile{ID: "first", Name: "one", Amount: 42}
	assertBackendWindow(t, f.ctx, projected, "first", first)
	assertBackendWindow(t, f.ctx, reduced, "first", SinkDefaultsReducedProfile(first))

	appendSuccessfully(t, f.ctx, store, "second", SinkDefaultsCreated{Name: "two"})
	second := SinkDefaultsProfile{ID: "second", Name: "two"}
	assertBackendCollection(t, f.ctx, projected, first, second)
	assertBackendCollection(t, f.ctx, reduced, SinkDefaultsReducedProfile(first), SinkDefaultsReducedProfile(second))
}

func assertBackendWindow[T comparable](t *testing.T, ctx context.Context, reader *readmodels.Reader[T], key readmodels.Key, want T) {
	t.Helper()
	awaitProjection(t, ctx, reader, key, func(value T) bool { return value == want })
	page, err := reader.Materialized().GetInstances(ctx, &readmodels.Window{Take: 1})
	if err != nil || len(page) != 1 || page[0] != want {
		t.Fatalf("GetInstances = %+v, %v; want [%+v]", page, err, want)
	}
}

func assertBackendCollection[T comparable](t *testing.T, ctx context.Context, reader *readmodels.Reader[T], first, second T) {
	t.Helper()
	awaitProjection(t, ctx, reader, "second", func(value T) bool { return value == second })
	all, err := reader.GetAll(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	assertSinkCollection(t, all, first, second)
}
