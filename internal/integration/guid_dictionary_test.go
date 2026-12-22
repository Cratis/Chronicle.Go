//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"context"
	"encoding/json"
	"maps"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	contracts "github.com/cratis/chronicle.go/contracts/readmodels"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/google/uuid"
)

type guidDictionaryChanged struct{ Values map[uuid.UUID]string }
type guidDictionaryModel struct{ Values map[uuid.UUID]string }

func TestKernelGuidDictionaryProjection(t *testing.T) {
	for _, mode := range []string{"automap", "explicit"} {
		t.Run(mode, func(t *testing.T) {
			registry := chronicle.NewRegistry()
			event, err := chronicle.RegisterEvent[guidDictionaryChanged](registry, events.WithID("guid-dictionary-changed"))
			if err != nil {
				t.Fatal(err)
			}
			model, err := chronicle.RegisterReadModel[guidDictionaryModel](registry, readmodels.WithIdentifier("guid-dictionary"))
			if err != nil {
				t.Fatal(err)
			}
			const observer = "guid-dictionary"
			auto := projections.AutoMap()
			var define func(*projections.FromBuilder[guidDictionaryModel, guidDictionaryChanged])
			if mode == "explicit" {
				auto = projections.NoAutoMap()
				define = func(from *projections.FromBuilder[guidDictionaryModel, guidDictionaryChanged]) {
					projections.Map(from, projections.Path[guidDictionaryModel, map[uuid.UUID]string]("Values"), projections.Path[guidDictionaryChanged, map[uuid.UUID]string]("Values"))
				}
			}
			builder := projections.NewBuilder(observer, model, auto)
			projections.From(builder, event, define)
			projection, err := builder.Build()
			if err != nil {
				t.Fatal(err)
			}
			if err := registry.AddProjection(projection); err != nil {
				t.Fatal(err)
			}
			f := newKernelFixture(t)
			client := f.client(registry, chronicle.WithEventTypeGenerationValidation(true))
			store, err := client.EventStore(f.ctx, f.storeName)
			if err != nil {
				t.Fatal(err)
			}
			artifacts, err := client.Artifacts(f.storeName)
			if err != nil {
				t.Fatal(err)
			}
			reader := readmodels.For(store.ReadModels(), model)
			a := uuid.MustParse("00112233-4455-6677-8899-aabbccddeeff")
			b := uuid.MustParse("abcdef01-2345-6789-abcd-ef0123456789")
			many := map[uuid.UUID]string{uuid.Nil: "zero", a: "first", b: ""}
			replacement := map[uuid.UUID]string{a: "updated"}
			empty := map[uuid.UUID]string{}
			assertModel := func(source events.SourceID, position events.SequenceNumber, want map[uuid.UUID]string) {
				t.Helper()
				key := readmodels.Key(source)
				raw := awaitGuidDictionaryModel(t, f, model.Identifier(), key, position)
				assertRawGuidDictionary(t, "model", raw, want)
				got, err := reader.Get(f.ctx, key)
				if err != nil || !got.Exists || got.Value.Values == nil || !maps.Equal(got.Value.Values, want) {
					t.Errorf("typed model = %+v, %v; raw model = %s; want %v", got, err, raw, want)
				}
			}
			appendAndRead := func(source events.SourceID, want map[uuid.UUID]string) events.SequenceNumber {
				t.Helper()
				result := appendSuccessfully(t, f.ctx, store, source, guidDictionaryChanged{Values: want})
				if result.Position == nil {
					t.Fatal("append returned no position")
				}
				stored, err := store.EventLog().ReadSource(f.ctx, source, eventsequences.SourceFilter{})
				if err != nil || len(stored) == 0 || stored[len(stored)-1].Context.SequenceNumber != *result.Position {
					t.Fatalf("stored event missing at %v: %d events, %v; raw history = %v", *result.Position, len(stored), err, f.read(source))
				}
				last := stored[len(stored)-1]
				assertRawGuidDictionary(t, "stored event", last.Content, want)
				decoded, err := events.Decode[guidDictionaryChanged](artifacts.Events, last)
				if err != nil || decoded.Values == nil || !maps.Equal(decoded.Values, want) {
					t.Errorf("typed event = %+v, %v; raw event = %s; want %v", decoded, err, last.Content, want)
				}
				assertModel(source, *result.Position, want)
				return *result.Position
			}
			appendAndRead("replaced", many)
			replacedAt := appendAndRead("replaced", replacement)
			appendAndRead("cleared", many)
			clearedAt := appendAndRead("cleared", empty)
			replayProjection(t, f, store, model.Descriptor(), observer)
			assertModel("replaced", replacedAt, replacement)
			assertModel("cleared", clearedAt, empty)
		})
	}
}

// Inspect the kernel reply before SDK decoding can reject altered key text.
func awaitGuidDictionaryModel(t *testing.T, f *kernelFixture, model readmodels.Identifier, key readmodels.Key, position events.SequenceNumber) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(f.ctx, 15*time.Second)
	defer cancel()
	client := contracts.NewReadModelsClient(f.conn)
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	var raw string
	for {
		got, err := client.GetInstanceByKey(ctx, &contracts.GetInstanceByKeyRequest{
			EventStore: string(f.storeName), Namespace: string(chronicle.DefaultNamespace),
			ReadModelIdentifier: string(model), EventSequenceId: string(events.EventLog), ReadModelKey: string(key),
		})
		if err != nil {
			t.Fatalf("raw projection read: %v; last reply: %s", err, raw)
		}
		raw = got.GetReadModel()
		if last := got.GetLastHandledEventSequenceNumber(); last != uint64(events.Unavailable) && last >= uint64(position) && raw != "" && raw != "null" {
			return []byte(raw)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("projection did not reach position %v: %s, %v", position, raw, ctx.Err())
		case <-ticker.C:
		}
	}
}

func assertRawGuidDictionary(t *testing.T, stage string, payload []byte, want map[uuid.UUID]string) {
	t.Helper()
	var raw struct{ Values map[string]json.RawMessage }
	if err := json.Unmarshal(payload, &raw); err != nil || raw.Values == nil || len(raw.Values) != len(want) {
		t.Errorf("raw %s = %s, %v; want %v", stage, payload, err, want)
		return
	}
	for key, value := range want {
		var got *string
		if err := json.Unmarshal(raw.Values[key.String()], &got); err != nil || got == nil || *got != value {
			t.Errorf("raw %s = %s; want %q at %s", stage, payload, value, key)
		}
	}
	t.Logf("raw %s: %s", stage, payload)
}
