//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"errors"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/contracts/eventtypes"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"github.com/cratis/chronicle.go/internal/wire"
)

type PublicAnnounced struct{ Value string }
type PrivateRecorded struct{ Value string }

func TestKernelEventTypeVisibilityGovernsLogAndOutboxAppends(t *testing.T) {
	f := newKernelFixture(t)
	registry := integrationRegistry[PublicAnnounced](t, events.WithPublic())
	if _, err := chronicle.RegisterEvent[PrivateRecorded](registry, events.WithPrivate()); err != nil {
		t.Fatal(err)
	}
	store, err := f.client(registry).EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	log := store.EventLog()
	outbox, err := store.EventSequence(events.Outbox)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("registered visibility", func(t *testing.T) {
		assertKernelEventTypeVisibility(t, f, "PublicAnnounced", eventtypes.EventTypeVisibility_Public)
		assertKernelEventTypeVisibility(t, f, "PrivateRecorded", eventtypes.EventTypeVisibility_Private)
	})
	for _, test := range []struct {
		name     string
		sequence *eventsequences.Sequence
		event    any
		want     eventsequences.AppendError
	}{
		{"public on event log", log, PublicAnnounced{Value: "wrong destination"}, eventsequences.PublicEventTypeCannotBeAppendedToEventLog},
		{"private on outbox", outbox, PrivateRecorded{Value: "wrong destination"}, eventsequences.PrivateEventTypeCannotBeAppendedToOutbox},
	} {
		t.Run(test.name, func(t *testing.T) {
			result, err := test.sequence.Append(f.ctx, events.SourceID(test.name), test.event)
			if err != nil || result.Disposition != eventsequences.Rejected || !errors.Is(result.Err(), test.want) {
				t.Fatalf("append = %+v, %v; want rejection with %v", result, err, test.want)
			}
		})
	}
	t.Run("public commits on outbox", func(t *testing.T) {
		result, err := outbox.Append(f.ctx, "outbox", PublicAnnounced{Value: "published"})
		if err != nil || result.Disposition != eventsequences.Committed || result.Err() != nil {
			t.Fatalf("outbox append: %+v, %v", result, err)
		}
	})
	t.Run("private commits on event log but mixed batch is atomic", func(t *testing.T) {
		const source events.SourceID = "mixed-batch"
		committed := appendSuccessfully(t, f.ctx, store, source, PrivateRecorded{Value: "recorded"})
		result, err := log.AppendMany(f.ctx, source, []any{PrivateRecorded{Value: "must not commit"}, PublicAnnounced{Value: "wrong destination"}})
		if err != nil || result.Disposition != eventsequences.Rejected || !errors.Is(result.Err(), eventsequences.PublicEventTypeCannotBeAppendedToEventLog) {
			t.Errorf("log batch: %+v, %v", result, err)
		}
		history := f.read(source)
		if len(history) != 1 || committed.Position == nil || history[0].GetContext().GetSequenceNumber() != uint64(*committed.Position) {
			t.Fatalf("log history after rejected batch: %v", history)
		}
	})
	t.Run("unspecified preserves stored visibility", func(t *testing.T) {
		legacy := f.client(integrationRegistry[PublicAnnounced](t))
		if _, err := legacy.EventStore(f.ctx, f.storeName); err != nil {
			t.Fatal(err)
		}
		assertKernelEventTypeVisibility(t, f, "PublicAnnounced", eventtypes.EventTypeVisibility_Public)
	})
}

func assertKernelEventTypeVisibility(t *testing.T, f *kernelFixture, id string, want eventtypes.EventTypeVisibility) {
	t.Helper()
	response, err := eventtypes.NewEventTypesClient(f.conn).AllEventTypeGenerations(f.ctx, &eventtypes.AllEventTypeGenerationsRequest{EventStore: string(f.storeName), EventTypeId: id})
	if err != nil {
		t.Fatal(err)
	}
	if err := wire.CheckEnvelope(response); err != nil {
		t.Fatal(err)
	}
	registrations := response.GetData()
	if len(registrations) != 1 || registrations[0].GetVisibility() != want {
		t.Fatalf("%s generations = %v, want one with visibility %v", id, registrations, want)
	}
}
