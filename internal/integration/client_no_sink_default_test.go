// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

//go:build integration

package integration_test

import (
	"errors"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	projectioncontracts "github.com/cratis/chronicle.go/contracts/projections"
	modelcontracts "github.com/cratis/chronicle.go/contracts/readmodels"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/metadata"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/cratis/chronicle.go/serialization"
	"github.com/google/uuid"
)

type SinkDefaultsAmountChanged struct {
	Amount int `json:"amount"`
}

type SinkDefaultsProfile struct {
	ID     string `json:"id" chronicle:"key"`
	Name   string `json:"name" chronicle:"set(SinkDefaultsCreated,from=Name)"`
	Amount int    `json:"amount" chronicle:"set(SinkDefaultsAmountChanged)"`
}

func TestKernelGlobalNoneReadsActiveProjectionBySource(t *testing.T) {
	f := newKernelFixture(t)
	r, model := immediateProjectionRegistry(t)
	client := f.client(r, chronicle.WithDefaultSinkType(readmodels.NoSink), chronicle.WithNamingPolicy(serialization.CamelCase))
	store, err := client.EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	if store.ReadModels().Catalog().Descriptors()[0].Sink().Type != readmodels.NoSink {
		t.Fatal("None default not registered")
	}
	assertRegisteredSink(t, f, model.Identifier(), readmodels.NoSink)
	assertRegisteredActiveProjection(t, f, model.Identifier())
	reader := readmodels.For(store.ReadModels(), model)
	correlation, err := metadata.ParseCorrelationID(uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	ctx := metadata.WithCorrelation(f.ctx, correlation)
	appendSuccessfully(t, ctx, store, "first", SinkDefaultsCreated{Name: "one"})
	appendSuccessfully(t, ctx, store, "first", SinkDefaultsAmountChanged{Amount: 42})
	appendSuccessfully(t, f.ctx, store, "second", SinkDefaultsCreated{Name: "two"})
	first := SinkDefaultsProfile{ID: "first", Name: "one", Amount: 42}
	second := SinkDefaultsProfile{ID: "second", Name: "two"}
	for _, want := range []SinkDefaultsProfile{first, second} {
		got, err := reader.Get(f.ctx, readmodels.Key(want.ID))
		if err != nil || !got.Exists || got.Value != want {
			t.Fatalf("Get(%q) = %+v, %v; want %+v", want.ID, got, err, want)
		}
	}
	all, err := reader.GetAll(f.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	assertSinkCollection(t, all, first, second)
	snapshots, err := reader.GetSnapshots(f.ctx, "first")
	if err != nil || len(snapshots) == 0 || snapshots[len(snapshots)-1].Instance != first {
		t.Fatalf("GetSnapshots(first) = %+v, %v; want last state %+v", snapshots, err, first)
	}
	watch, err := reader.Watch(f.ctx)
	if watch != nil {
		_ = watch.Close()
	}
	if watch != nil || !errors.Is(err, chronicle.ErrUnsupported) {
		t.Fatalf("Watch opened subscription = %t, error = %v; want ErrUnsupported", watch != nil, err)
	}
	if got, err := reader.Materialized().GetInstances(f.ctx, &readmodels.Window{Take: 1}); len(got) != 0 || !errors.Is(err, chronicle.ErrUnsupported) {
		t.Fatalf("GetInstances = %+v, %v; want ErrUnsupported", got, err)
	}
}

func assertSinkCollection[T comparable](t *testing.T, all readmodels.Collection[T], first, second T) {
	t.Helper()
	if len(all.Instances) != 2 || !all.Instances[0].Exists || !all.Instances[1].Exists {
		t.Fatalf("GetAll = %+v; want two present instances", all)
	}
	a, b := all.Instances[0].Value, all.Instances[1].Value
	if (a != first || b != second) && (a != second || b != first) {
		t.Fatalf("GetAll = %+v; want %+v and %+v", all, first, second)
	}
}

func assertRegisteredSink(t *testing.T, f *kernelFixture, model readmodels.Identifier, want readmodels.SinkType) {
	t.Helper()
	definitions, err := modelcontracts.NewReadModelsClient(f.conn).GetDefinitions(f.ctx, &modelcontracts.GetDefinitionsRequest{EventStore: string(f.storeName)})
	if err != nil {
		t.Fatal(err)
	}
	for _, definition := range definitions.GetReadModels() {
		if definition.GetType().GetIdentifier() == string(model) {
			if got := definition.GetSink().GetTypeId(); got != string(want) {
				t.Fatalf("registered sink for %s = %q; want %s", model, got, want)
			}
			return
		}
	}
	t.Fatalf("registered model %s missing", model)
}

func assertRegisteredActiveProjection(t *testing.T, f *kernelFixture, model readmodels.Identifier) {
	t.Helper()
	producers, err := projectioncontracts.NewProjectionsClient(f.conn).GetAllDefinitions(f.ctx, &projectioncontracts.GetAllDefinitionsRequest{EventStore: string(f.storeName)})
	if err != nil {
		t.Fatal(err)
	}
	var producer *projectioncontracts.ProjectionDefinition
	for _, definition := range producers.GetItems() {
		if definition.GetReadModel() == string(model) {
			producer = definition
		}
	}
	if producer == nil {
		t.Fatal("registered projection missing", producers)
	}
	if !producer.GetIsActive() || !producer.GetIsRewindable() {
		t.Fatal("None changed authored producer flags", producers)
	}
}

func TestKernelGlobalNoneKeepsExplicitMongoDBOverride(t *testing.T) {
	f := newKernelFixture(t)
	r, model := immediateProjectionRegistry(t, readmodels.WithSink(readmodels.Sink{Type: readmodels.MongoDB}))
	client := f.client(r, chronicle.WithDefaultSinkType(readmodels.NoSink), chronicle.WithNamingPolicy(serialization.CamelCase))
	store, err := client.EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	reader := readmodels.For(store.ReadModels(), model)
	if store.ReadModels().Catalog().Descriptors()[0].Sink().Type != readmodels.MongoDB {
		t.Fatal("explicit materialized sink lost")
	}
	appendSuccessfully(t, f.ctx, store, events.SourceID("source"), SinkDefaultsCreated{Name: "materialized"})
	awaitProjection(t, f.ctx, reader, readmodels.Key("source"), func(value SinkDefaultsProfile) bool {
		return value.Name == "materialized"
	})
}

func TestKernelGlobalNoneKeepsPassiveReducerLocal(t *testing.T) {
	f := newKernelFixture(t)
	r, model, _ := reducerIntegrationRegistry(t, true)
	client := f.client(r, chronicle.WithDefaultSinkType(readmodels.NoSink))
	store, err := client.EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	appendSuccessfully(t, f.ctx, store, events.SourceID("account"), ReducedAmountChanged{-100})
	appendSuccessfully(t, f.ctx, store, events.SourceID("account"), ReducedAmountChanged{40})
	reader := readmodels.For(store.ReadModels(), model)
	result, err := reader.Get(f.ctx, readmodels.Key("account"))
	if err != nil || !result.Exists {
		t.Fatalf("passive None fold=%#v error=%v", result, err)
	}
	if result.Value.Amount != -80 {
		t.Fatal("passive None fold differs", result.Value)
	}
}

func immediateProjectionRegistry(t *testing.T, options ...readmodels.ModelOption) (*chronicle.Registry, readmodels.Model[SinkDefaultsProfile]) {
	t.Helper()
	r := chronicle.NewRegistry()
	if _, err := chronicle.RegisterEvent[SinkDefaultsCreated](r); err != nil {
		t.Fatal(err)
	}
	if _, err := chronicle.RegisterEvent[SinkDefaultsAmountChanged](r); err != nil {
		t.Fatal(err)
	}
	model, err := chronicle.RegisterReadModel[SinkDefaultsProfile](r, options...)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.AddProjection(projections.ModelBound(model)); err != nil {
		t.Fatal(err)
	}
	return r, model
}
