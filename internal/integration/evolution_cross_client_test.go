//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/contracts/eventstores"
	"github.com/cratis/chronicle.go/contracts/eventtypes"
	"github.com/cratis/chronicle.go/contracts/sequences"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"github.com/cratis/chronicle.go/internal/evolutionwitness"
	"github.com/cratis/chronicle.go/internal/wire"
	"github.com/cratis/chronicle.go/metadata"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/reactors"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/google/uuid"
)

const witnessProjectionID = "cross-client-units-total"

type CrossClientUnitsTotal struct {
	Total int32
	Count int32
}

type witnessDelivery struct {
	value      evolutionwitness.UnitsRecordedV1
	eventType  events.TypeID
	generation events.Generation
	source     events.SourceID
}

type HistoricalUnitsReactor struct{ deliveries chan witnessDelivery }

func (r *HistoricalUnitsReactor) Observe(ctx context.Context, event evolutionwitness.UnitsRecordedV1, ec events.Context) error {
	select {
	case r.deliveries <- witnessDelivery{event, ec.EventType.ID, ec.EventType.Generation, ec.SourceID}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestKernelTwoGenerationCrossClientEvolution(t *testing.T) {
	for _, order := range []struct {
		name        string
		csharpFirst bool
	}{{"csharp-first", true}, {"go-first", false}} {
		t.Run(order.name, func(t *testing.T) {
			capture := evolutionwitness.Load(t, "../../serialization/testdata/evolution-witness/profile.json")
			f := newKernelFixture(t)
			if order.csharpFirst {
				response, err := eventstores.NewEventStoresClient(f.conn).EnsureEventStore(f.ctx, &eventstores.EnsureEventStoreRequest{Name: string(f.storeName)})
				if err != nil {
					t.Fatal(err)
				}
				if err := wire.CheckEnvelope(response); err != nil {
					t.Fatal(err)
				}
				registerCapturedEvolution(f, capture.Registration)
			}
			deliveries := make(chan witnessDelivery, 8)
			client, store, model := openEvolutionWitnessStore(f, deliveries)
			if !order.csharpFirst {
				registerCapturedEvolution(f, capture.Registration)
			}
			assertStoredEvolutionGenerations(f)

			source := events.SourceID("cross-client-units")
			goValue := evolutionwitness.UnitsRecorded{Name: "go-current", Units: 7, Kind: "entered"}
			appendCapturedEvolution(f, source, capture.Generation1)
			appendSuccessfully(t, f.ctx, store, source, goValue)
			assertEvolutionHistory(f, client, store, source, capture.Generation2, goValue)
			assertHistoricalUnitsDeliveries(f, source, deliveries)

			reader := readmodels.For(store.ReadModels(), model)
			key := readmodels.Key(source)
			want := CrossClientUnitsTotal{Total: 10, Count: 2}
			before := awaitProjection(t, f.ctx, reader, key, func(total CrossClientUnitsTotal) bool { return total == want })
			replayProjection(t, f, store, model.Descriptor(), witnessProjectionID)
			after, err := reader.Get(f.ctx, key)
			if err != nil || after.Value != before.Value {
				t.Fatalf("replay changed projection: before=%+v after=%+v err=%v", before, after, err)
			}
		})
	}
}

func openEvolutionWitnessStore(f *kernelFixture, deliveries chan witnessDelivery) (*chronicle.Client, *chronicle.EventStore, readmodels.Model[CrossClientUnitsTotal]) {
	f.t.Helper()
	registry, current := evolutionwitness.Registry(f.t)
	if err := chronicle.RegisterReactor[*HistoricalUnitsReactor](registry, func() *HistoricalUnitsReactor {
		return &HistoricalUnitsReactor{deliveries}
	}, reactors.WithID("cross-client-units-v1")); err != nil {
		f.t.Fatal(err)
	}
	model, err := chronicle.RegisterReadModel[CrossClientUnitsTotal](registry)
	if err != nil {
		f.t.Fatal(err)
	}
	builder := projections.NewBuilder(witnessProjectionID, model, projections.WithInitialValues(CrossClientUnitsTotal{}))
	projections.From(builder, current, func(from *projections.FromBuilder[CrossClientUnitsTotal, evolutionwitness.UnitsRecorded]) {
		projections.Add(from, projections.Path[CrossClientUnitsTotal, int32]("Total"), projections.Path[evolutionwitness.UnitsRecorded, int32]("Units"))
		projections.Increment(from, projections.Path[CrossClientUnitsTotal, int32]("Count"))
	})
	declaration, err := builder.Build()
	if err != nil {
		f.t.Fatal(err)
	}
	if err := registry.AddProjection(declaration); err != nil {
		f.t.Fatal(err)
	}
	client := f.client(registry, evolutionwitness.Options(registry)...)
	store, err := client.EventStore(f.ctx, f.storeName)
	requireNamingRecordRegistration(f.t, "Go", err)
	return client, store, model
}

func registerCapturedEvolution(f *kernelFixture, request *eventtypes.RegisterEventTypesRequest) {
	f.t.Helper()
	// Only route to this test's store; do not rebuild or normalize the envelope.
	request.EventStore = string(f.storeName)
	response, err := eventtypes.NewEventTypesClient(f.conn).RegisterEventTypes(f.ctx, request)
	if err == nil {
		err = wire.CheckEnvelope(response)
	}
	requireNamingRecordRegistration(f.t, "captured C#", err)
}

func assertStoredEvolutionGenerations(f *kernelFixture) {
	f.t.Helper()
	response, err := eventtypes.NewEventTypesClient(f.conn).AllEventTypeGenerations(f.ctx, &eventtypes.AllEventTypeGenerationsRequest{
		EventStore: string(f.storeName), EventTypeId: evolutionwitness.EventID,
	})
	if err != nil {
		f.t.Fatal(err)
	}
	if err := wire.CheckEnvelope(response); err != nil {
		f.t.Fatal(err)
	}
	generations := make(map[uint32]bool)
	for _, generation := range response.GetData() {
		if generation.GetType().GetId() != evolutionwitness.EventID || generation.GetSchema() == "" || generation.GetSchema() == "{}" {
			f.t.Fatalf("expected a real schema for each generation: %v", generation)
		}
		generations[generation.GetType().GetGeneration()] = true
	}
	if len(response.GetData()) != 2 || !generations[1] || !generations[2] {
		f.t.Fatalf("expected stored generations 1 and 2, got %v", response.GetData())
	}
}

func appendCapturedEvolution(f *kernelFixture, source events.SourceID, payload json.RawMessage) {
	f.t.Helper()
	response, err := sequences.NewEventSequencesClient(f.conn).Append(f.ctx, &sequences.AppendRequest{
		EventStore: string(f.storeName), Namespace: string(chronicle.DefaultNamespace), EventSequenceId: "event-log", EventSourceId: string(source),
		EventType: &sequences.EventType{Id: evolutionwitness.EventID, Generation: 1}, Content: string(payload),
		CorrelationId: wire.Guid(metadata.CorrelationID(uuid.New())), Occurred: &sequences.SerializableDateTimeOffset{Value: wire.DateTimeOffset(time.Now().UTC())},
		CausedBy: &sequences.Identity{}, ConcurrencyScope: &sequences.ConcurrencyScope{SequenceNumber: uint64(events.Unavailable)},
	})
	if err != nil {
		f.t.Fatal(err)
	}
	if err := wire.CheckEnvelope(response); err != nil {
		f.t.Fatal(err)
	}
	if !response.GetResponse().GetIsSuccess() {
		f.t.Fatalf("captured C# append failed: %v", response)
	}
}

func assertEvolutionHistory(f *kernelFixture, client *chronicle.Client, store *chronicle.EventStore, source events.SourceID, captured json.RawMessage, goValue evolutionwitness.UnitsRecorded) {
	f.t.Helper()
	catalog, _, err := client.Catalogs(f.storeName)
	if err != nil {
		f.t.Fatal(err)
	}
	history, err := store.EventLog().ReadSource(f.ctx, source, eventsequences.SourceFilter{})
	if err != nil || len(history) != 2 {
		f.t.Fatalf("expected both writes in source history: count=%d err=%v", len(history), err)
	}
	for i, want := range []struct {
		previous evolutionwitness.UnitsRecordedV1
		current  evolutionwitness.UnitsRecorded
	}{
		{evolutionwitness.UnitsRecordedV1{Label: "csharp-legacy", Units: 3}, evolutionwitness.UnitsRecorded{Name: "csharp-legacy", Units: 3, Kind: "legacy"}},
		{evolutionwitness.UnitsRecordedV1{Label: goValue.Name, Units: goValue.Units}, goValue},
	} {
		previous, err := events.Decode[evolutionwitness.UnitsRecordedV1](catalog, history[i])
		if err != nil || previous != want.previous {
			f.t.Fatalf("event %d as generation 1 = %+v, want %+v; err=%v", i, previous, want.previous, err)
		}
		current, err := events.Decode[evolutionwitness.UnitsRecorded](catalog, history[i])
		if err != nil || current != want.current {
			f.t.Fatalf("event %d as generation 2 = %+v, want %+v; err=%v", i, current, want.current, err)
		}
	}
	assertGoStoredEvolutionNames(f, source, captured, history[1], goValue)
}

func assertGoStoredEvolutionNames(f *kernelFixture, source events.SourceID, captured json.RawMessage, goEvent events.Appended, value evolutionwitness.UnitsRecorded) {
	f.t.Helper()
	var want, got map[string]any
	if err := json.Unmarshal(captured, &want); err != nil {
		f.t.Fatal(err)
	}
	for key, replacement := range map[string]any{"name": value.Name, "units": float64(value.Units), "kind": value.Kind} {
		if _, ok := want[key]; !ok {
			f.t.Fatalf("missing %s in captured C# payload: %s", key, captured)
		}
		want[key] = replacement
	}
	for _, raw := range f.read(source) {
		if raw.GetId() != goEvent.ID {
			continue
		}
		if ref := raw.GetContext().GetEventType(); ref.GetId() != evolutionwitness.EventID || ref.GetGeneration() != 2 {
			f.t.Fatalf("expected Go write stored as generation 2, got %v", ref)
		}
		if err := json.Unmarshal([]byte(raw.GetContent()), &got); err != nil || !reflect.DeepEqual(got, want) {
			f.t.Fatalf("Go storage = %s, want C# names with Go values %v; err=%v", raw.GetContent(), want, err)
		}
		return
	}
	f.t.Fatal("Go event missing from raw source history")
}

func assertHistoricalUnitsDeliveries(f *kernelFixture, source events.SourceID, deliveries <-chan witnessDelivery) {
	f.t.Helper()
	remaining := map[evolutionwitness.UnitsRecordedV1]bool{
		{Label: "csharp-legacy", Units: 3}: true,
		{Label: "go-current", Units: 7}:    true,
	}
	for len(remaining) != 0 {
		select {
		case delivered := <-deliveries:
			if delivered.source != source || delivered.eventType != evolutionwitness.EventID || delivered.generation != 1 || !remaining[delivered.value] {
				f.t.Fatalf("unexpected historical reactor delivery: %+v, remaining %v", delivered, remaining)
			}
			delete(remaining, delivered.value)
		case <-f.ctx.Done():
			f.t.Fatalf("historical reactor missing deliveries %v: %v", remaining, f.ctx.Err())
		}
	}
}
