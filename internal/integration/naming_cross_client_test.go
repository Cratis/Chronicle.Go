//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/contracts/eventstores"
	"github.com/cratis/chronicle.go/contracts/eventtypes"
	"github.com/cratis/chronicle.go/contracts/sequences"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"github.com/cratis/chronicle.go/internal/wire"
	"github.com/cratis/chronicle.go/metadata"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/cratis/chronicle.go/serialization"
	"github.com/google/uuid"
)

const namingRecordEventID = "cross-client-naming-record"

type NamingRecord struct {
	URLValue string
	ID       string `json:"Id"`
	Details  NamingRecordDetail
}

type NamingRecordDetail struct {
	URLValue    string
	DisplayName string
}

type ExplicitNamingRecord struct {
	URLValue string                     `json:"url_value"`
	ID       string                     `json:"Id"`
	Details  ExplicitNamingRecordDetail `json:"details"`
}

type ExplicitNamingRecordDetail struct {
	URLValue    string `json:"uri"`
	DisplayName string `json:"display_name"`
}

type capturedNamingRecord struct {
	Policy       string
	DeclaredType string
	Payload      json.RawMessage
	EventSchema  json.RawMessage
}

func TestKernelCrossClientRecordNaming(t *testing.T) {
	captures := loadCapturedNamingRecords(t)
	explicit := captures["DefaultNamingPolicy/ExplicitNamingRecord"]
	details := NamingRecordDetail{"https://example.test/nested", "Nested value"}
	t.Run("default", func(t *testing.T) {
		want := NamingRecord{"https://example.test/record", "csharp-record", details}
		goValue := want
		goValue.ID = "go-record"
		runNamingRecordOrders(t, captures["DefaultNamingPolicy/NamingRecord"], serialization.PreservePropertyNames, "Id", want, goValue)
	})
	t.Run("camel-case", func(t *testing.T) {
		type NamingRecord struct {
			URLValue string
			ID       string `json:"id"`
			Details  NamingRecordDetail
		}
		want := NamingRecord{"https://example.test/record", "csharp-record", details}
		goValue := want
		goValue.ID = "go-record"
		runNamingRecordOrders(t, captures["CamelCaseNamingPolicy/NamingRecord"], serialization.CamelCase, "id", want, goValue)
	})
	t.Run("explicit", func(t *testing.T) {
		want := ExplicitNamingRecord{"https://example.test/tagged", "csharp-tagged", ExplicitNamingRecordDetail{"https://example.test/detail", "Tagged value"}}
		goValue := want
		goValue.ID = "go-record"
		runNamingRecordOrders(t, explicit, serialization.PreservePropertyNames, "Id", want, goValue)
	})
	t.Run("same-generation-rename", func(t *testing.T) {
		assertNamingRecordRenameRefused(t, explicit)
	})
}

func loadCapturedNamingRecords(t *testing.T) map[string]capturedNamingRecord {
	t.Helper()
	data, err := os.ReadFile("../../serialization/testdata/naming-records/profile.json")
	if err != nil {
		t.Fatal(err)
	}
	var capture struct{ Profiles []capturedNamingRecord }
	if err := json.Unmarshal(data, &capture); err != nil {
		t.Fatal(err)
	}
	result := make(map[string]capturedNamingRecord)
	for _, profile := range capture.Profiles {
		result[profile.Policy+"/"+profile.DeclaredType] = profile
	}
	return result
}

func runNamingRecordOrders[T comparable](t *testing.T, capture capturedNamingRecord, policy serialization.NamingPolicy, identityName string, csValue, goValue T) {
	t.Helper()
	if len(capture.EventSchema) == 0 || len(capture.Payload) == 0 {
		t.Fatal("missing packaged record capture")
	}
	for _, order := range []struct {
		name        string
		csharpFirst bool
	}{{"csharp-first", true}, {"go-first", false}} {
		t.Run(order.name, func(t *testing.T) {
			f := newKernelFixture(t)
			if order.csharpFirst {
				seedCapturedNamingRecord(f, capture.EventSchema)
			}
			client, store, model := openNamingRecordStore[T](f, capture.DeclaredType, policy)
			if !order.csharpFirst {
				requireNamingRecordRegistration(t, "C#", registerNamingRecordSchema(f, string(capture.EventSchema)))
			}
			assertStoredNamingRecordShape(f, capture.EventSchema)
			assertNamingRecordExchange(f, client, store, model, capture.Payload, identityName, csValue, goValue)
		})
	}
}

func openNamingRecordStore[T any](f *kernelFixture, name string, policy serialization.NamingPolicy) (*chronicle.Client, *chronicle.EventStore, readmodels.Model[T]) {
	f.t.Helper()
	registry := chronicle.NewRegistry()
	event, err := chronicle.RegisterEvent[T](registry, events.WithID(namingRecordEventID), events.WithGeneration(1))
	if err != nil {
		f.t.Fatal(err)
	}
	model, err := chronicle.RegisterReadModel[T](registry, readmodels.WithIdentifier(readmodels.Identifier(name)))
	if err != nil {
		f.t.Fatal(err)
	}
	if err := registry.AddProjection(projections.ModelBound(model, projections.FromEvent(event))); err != nil {
		f.t.Fatal(err)
	}
	client := f.client(registry, chronicle.WithNamingPolicy(policy), chronicle.WithEventTypeGenerationValidation(true))
	store, err := client.EventStore(f.ctx, f.storeName)
	requireNamingRecordRegistration(f.t, "Go", err)
	return client, store, model
}

func seedCapturedNamingRecord(f *kernelFixture, schema json.RawMessage) {
	f.t.Helper()
	response, err := eventstores.NewEventStoresClient(f.conn).EnsureEventStore(f.ctx, &eventstores.EnsureEventStoreRequest{Name: string(f.storeName)})
	if err != nil {
		f.t.Fatal(err)
	}
	if err := wire.CheckEnvelope(response); err != nil {
		f.t.Fatal(err)
	}
	requireNamingRecordRegistration(f.t, "C#", registerNamingRecordSchema(f, string(schema)))
}

func registerNamingRecordSchema(f *kernelFixture, schema string) error {
	response, err := eventtypes.NewEventTypesClient(f.conn).RegisterEventTypes(f.ctx, &eventtypes.RegisterEventTypesRequest{
		EventStore: string(f.storeName), DisableValidation: false,
		Types: []*eventtypes.EventTypeRegistration{{
			Type: &eventtypes.EventType{Id: namingRecordEventID, Generation: 1}, Schema: schema,
			Generations: []*eventtypes.EventTypeGenerationDefinition{{Generation: 1, Schema: schema}},
		}},
	})
	if err != nil {
		return err
	}
	return wire.CheckEnvelope(response)
}

func requireNamingRecordRegistration(t *testing.T, producer string, err error) {
	t.Helper()
	if err != nil {
		var envelope *chronicle.EnvelopeError
		if errors.As(err, &envelope) {
			t.Logf("kernel exceptions: %v; validation: %v", envelope.ExceptionMessages, envelope.ValidationResults)
		}
		t.Fatalf("%s registration failed: %v", producer, err)
	}
}

func storedNamingRecordSchema(f *kernelFixture) string {
	f.t.Helper()
	response, err := eventtypes.NewEventTypesClient(f.conn).AllEventTypeGenerations(f.ctx, &eventtypes.AllEventTypeGenerationsRequest{
		EventStore: string(f.storeName), EventTypeId: namingRecordEventID,
	})
	if err != nil {
		f.t.Fatal(err)
	}
	if err := wire.CheckEnvelope(response); err != nil {
		f.t.Fatal(err)
	}
	generations := response.GetData()
	if len(generations) != 1 || generations[0].GetType().GetGeneration() != 1 {
		f.t.Fatalf("expected only generation 1: %v", generations)
	}
	return generations[0].GetSchema()
}

func assertStoredNamingRecordShape(f *kernelFixture, captured json.RawMessage) {
	f.t.Helper()
	type shape struct {
		Properties map[string]shape
		Required   []string
	}
	var got, want shape
	stored := storedNamingRecordSchema(f)
	if err := json.Unmarshal([]byte(stored), &got); err != nil {
		f.t.Fatal(err)
	}
	if err := json.Unmarshal(captured, &want); err != nil {
		f.t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		f.t.Fatalf("stored property names or required lists differ: kernel=%s, C#=%s", stored, captured)
	}
}

func assertNamingRecordExchange[T comparable](f *kernelFixture, client *chronicle.Client, store *chronicle.EventStore, model readmodels.Model[T], payload json.RawMessage, identityName string, csValue, goValue T) {
	f.t.Helper()
	var wantJSON map[string]any
	if err := json.Unmarshal(payload, &wantJSON); err != nil {
		f.t.Fatal(err)
	}
	csID, ok := wantJSON[identityName].(string)
	if !ok || csID == "" {
		f.t.Fatalf("missing identity %q in captured payload %s", identityName, payload)
	}
	csSource, goSource := events.SourceID(csID), events.SourceID("go-record")
	appendCapturedNamingRecord(f, csSource, payload)
	appendSuccessfully(f.t, f.ctx, store, goSource, goValue)

	artifacts, err := client.Artifacts(f.storeName)
	if err != nil {
		f.t.Fatal(err)
	}
	stored, err := store.EventLog().ReadSource(f.ctx, csSource, eventsequences.SourceFilter{})
	if err != nil || len(stored) != 1 {
		f.t.Fatalf("read C# event: got %d events, err=%v", len(stored), err)
	}
	got, err := events.Decode[T](artifacts.Events, stored[0])
	if err != nil || got != csValue {
		f.t.Fatalf("decoded C# event = %#v, want %#v, err=%v", got, csValue, err)
	}

	// Compare raw Go storage against the packaged client's keys, not Go's decoder.
	wantJSON[identityName] = string(goSource)
	raw := f.read(goSource)
	if len(raw) != 1 || raw[0].GetContext().GetEventType().GetId() != namingRecordEventID || raw[0].GetContext().GetEventType().GetGeneration() != 1 {
		f.t.Fatalf("expected a single Go event of the shared type and generation: %v", raw)
	}
	var gotJSON map[string]any
	if err := json.Unmarshal([]byte(raw[0].GetContent()), &gotJSON); err != nil {
		f.t.Fatal(err)
	}
	if !reflect.DeepEqual(gotJSON, wantJSON) {
		f.t.Fatalf("stored Go event = %s, want C# names and Go identity: %v", raw[0].GetContent(), wantJSON)
	}

	reader := readmodels.For(store.ReadModels(), model)
	awaitProjection(f.t, f.ctx, reader, readmodels.Key(csSource), func(value T) bool { return value == csValue })
	awaitProjection(f.t, f.ctx, reader, readmodels.Key(goSource), func(value T) bool { return value == goValue })
}

func appendCapturedNamingRecord(f *kernelFixture, source events.SourceID, payload json.RawMessage) {
	f.t.Helper()
	response, err := sequences.NewEventSequencesClient(f.conn).Append(f.ctx, &sequences.AppendRequest{
		EventStore: string(f.storeName), Namespace: string(chronicle.DefaultNamespace), EventSequenceId: "event-log", EventSourceId: string(source),
		EventType: &sequences.EventType{Id: namingRecordEventID, Generation: 1}, Content: string(payload),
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

func assertNamingRecordRenameRefused(t *testing.T, capture capturedNamingRecord) {
	t.Helper()
	f := newKernelFixture(t)
	seedCapturedNamingRecord(f, capture.EventSchema)
	before := storedNamingRecordSchema(f)
	var renamed map[string]json.RawMessage
	if err := json.Unmarshal(capture.EventSchema, &renamed); err != nil {
		t.Fatal(err)
	}
	var properties map[string]json.RawMessage
	if err := json.Unmarshal(renamed["properties"], &properties); err != nil {
		t.Fatal(err)
	}
	property, ok := properties["url_value"]
	if !ok {
		t.Fatal("captured schema has no url_value to rename")
	}
	delete(properties, "url_value")
	properties["renamed_url_value"] = property
	var err error
	renamed["properties"], err = json.Marshal(properties)
	if err != nil {
		t.Fatal(err)
	}
	var required []string
	if err := json.Unmarshal(renamed["required"], &required); err != nil {
		t.Fatal(err)
	}
	for i, name := range required {
		if name == "url_value" {
			required[i] = "renamed_url_value"
		}
	}
	renamed["required"], err = json.Marshal(required)
	if err != nil {
		t.Fatal(err)
	}
	changed, err := json.Marshal(renamed)
	if err != nil {
		t.Fatal(err)
	}
	err = registerNamingRecordSchema(f, string(changed))
	var envelope *chronicle.EnvelopeError
	if !errors.As(err, &envelope) || !envelope.Authorized || len(envelope.ExceptionMessages) == 0 {
		t.Fatalf("expected an authorized kernel refusal for the same-generation rename, got %v", err)
	}
	if after := storedNamingRecordSchema(f); after != before {
		t.Fatalf("refused rename changed generation 1: before=%s, after=%s", before, after)
	}
}
