// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/cratis/chronicle.go/contracts/sequences"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type generationReleaseValue string

var generationReleaseDecodes atomic.Int32

func (v *generationReleaseValue) UnmarshalJSON(data []byte) error {
	generationReleaseDecodes.Add(1)
	return json.Unmarshal(data, (*string)(v))
}

type generationReleaseCurrent struct {
	Value generationReleaseValue `chronicle:"pii"`
}
type generationReleasePrevious generationReleaseCurrent

func generationReleaseRegistry(t *testing.T) *Registry {
	t.Helper()
	r := NewRegistry()
	current, err := RegisterEvent[generationReleaseCurrent](r, events.WithID("generation-release"), events.WithGeneration(2))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := RegisterEventGeneration[generationReleasePrevious](r, current, 1); err != nil {
		t.Fatal(err)
	}
	return r
}

func generationReleaseRead() *sequences.QueryResult_IEnumerable_AppendedEventResponse {
	return &sequences.QueryResult_IEnumerable_AppendedEventResponse{IsAuthorized: true, Data: []*sequences.AppendedEventResponse{{
		Context: &sequences.EventContext{
			EventType: &sequences.EventType{Id: "generation-release", Generation: 2},
			Occurred:  &sequences.SerializableDateTimeOffset{Value: "2026-01-01T00:00:00Z"},
		},
		Content:             `{"Value":"current"}`,
		GenerationalContent: []*sequences.KeyValuePair_Int32_String{{Key: 1, Value: `{"Value":"alternate"}`}},
	}}}
}

func readGenerationReleaseEvent(t *testing.T, ctx context.Context, store *EventStore) events.Appended {
	t.Helper()
	values, err := store.EventLog().ReadFrom(ctx, 0, eventsequences.FromFilter{})
	if err != nil || len(values) != 1 {
		t.Fatal("expected a single raw event")
	}
	return values[0]
}

func assertGenerationReleaseDecode(t *testing.T, catalog *events.Catalog, appended events.Appended, allowed bool) {
	t.Helper()
	before := generationReleaseDecodes.Load()
	decoded, err := events.Decode[generationReleasePrevious](catalog, appended)
	calls := generationReleaseDecodes.Load() - before
	if allowed {
		if err != nil || decoded.Value != "alternate" || calls != 1 {
			t.Fatalf("expected alternate decode, codec calls: %d", calls)
		}
	} else if !errors.Is(err, ErrUnsupported) || decoded != (generationReleasePrevious{}) || calls != 0 {
		t.Fatalf("expected ErrUnsupported before decode, codec calls: %d", calls)
	}
}

func TestProtectedReadRequiresVerifiedInlineGeneration(t *testing.T) {
	for _, tc := range []struct {
		name, version string
		option        ClientOption
		allowed       bool
	}{
		{name: "old", version: "19.181.2"},
		{name: "fixed", version: "19.181.3", allowed: true},
		{name: "unknown"},
		{name: "skip compatibility", version: "19.181.3", option: WithSkipCompatibilityCheck()},
		{name: "skip keep alive", version: "19.181.3", option: WithSkipKeepAlive()},
		{name: "event types only", version: "19.181.3", option: WithRegistrationMode(RegistrationEventTypesOnly)},
		{name: "deployment", version: "19.181.3", option: WithRegistrationMode(RegistrationAtDeployment)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			options := []ClientOption{WithRegistry(generationReleaseRegistry(t))}
			if tc.option != nil {
				options = append(options, tc.option)
			}
			f := newReconnectFixture(t, &supervisedKernel{readFrom: generationReleaseRead}, tc.version, options...)
			store, err := f.client.EventStore(f.ctx, "store")
			if err != nil {
				t.Fatal("store registration failed")
			}
			assertGenerationReleaseDecode(t, store.EventTypes(), readGenerationReleaseEvent(t, f.ctx, store), tc.allowed)
		})
	}
}

func TestProtectedReadProvenanceSurvivesReconnectButNotJSON(t *testing.T) {
	f := newReconnectFixture(t, &supervisedKernel{readFrom: generationReleaseRead}, "19.181.3", WithRegistry(generationReleaseRegistry(t)))
	store, err := f.client.EventStore(f.ctx, "store")
	if err != nil {
		t.Fatal("store registration failed")
	}
	first := f.awaitConnected(t)
	original := readGenerationReleaseEvent(t, f.ctx, store)
	f.reconnectTo(t, "19.181.2", first.Generation)
	assertGenerationReleaseDecode(t, store.EventTypes(), readGenerationReleaseEvent(t, f.ctx, store), false)
	assertGenerationReleaseDecode(t, store.EventTypes(), original, true)
	data, err := json.Marshal(original)
	if err != nil {
		t.Fatal("could not serialize the read result")
	}
	var restored events.Appended
	if err := json.Unmarshal(data, &restored); err != nil {
		t.Fatal("could not deserialize the read result")
	}
	assertGenerationReleaseDecode(t, store.EventTypes(), restored, false)

	// Decode different bytes into the value that already carries release evidence.
	replacement := []byte(`{"GenerationalContent":{"1":{"Value":"replacement"}}}`)
	if err := json.Unmarshal(replacement, &original); err != nil {
		t.Fatal("could not replace alternate content through JSON")
	}
	assertGenerationReleaseDecode(t, store.EventTypes(), original, false)
}

func TestEmbeddedAppendedDecodesAlongsideOwnFields(t *testing.T) {
	var wrapper struct {
		events.Appended
		Extra int
	}
	if err := json.Unmarshal([]byte(`{"ID":"read","Extra":7}`), &wrapper); err != nil || wrapper.ID != "read" || wrapper.Extra != 7 {
		t.Fatal("JSON did not populate the embedded and owning fields")
	}
}

func TestProtectedReadDoesNotDispatchAfterFailedGenerationRegistration(t *testing.T) {
	var refuse atomic.Bool
	kernel := &supervisedKernel{readFrom: generationReleaseRead, register: func(context.Context) error {
		if refuse.Load() {
			return status.Error(codes.PermissionDenied, "registration refused")
		}
		return nil
	}}
	f := newReconnectFixture(t, kernel, "19.181.3", WithRegistry(generationReleaseRegistry(t)))
	store, err := f.client.EventStore(f.ctx, "store")
	if err != nil {
		t.Fatal("store registration failed")
	}
	first := f.awaitConnected(t)
	refuse.Store(true)
	f.reconnectTo(t, "19.181.3", first.Generation)
	if values, err := store.EventLog().ReadFrom(f.ctx, 0, eventsequences.FromFilter{}); err == nil || len(values) != 0 || f.conn.count("FromSequenceNumber") != 0 {
		t.Fatal("read must not dispatch without successful event-type registration")
	}
}
