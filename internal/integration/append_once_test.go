//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"errors"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/contracts/namespaces"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"github.com/cratis/chronicle.go/internal/wire"
)

func TestKernelAppendOnce(t *testing.T) {
	fixture := newKernelFixture(t)
	client := fixture.client(integrationRegistry[CustomerRegistered](t, events.WithID("go-append-once")))
	ctx := fixture.ctx
	if _, err := client.EventStore(ctx, fixture.storeName); err != nil {
		t.Fatal(err)
	}
	if err := client.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	const namespace = "aonce001"
	ensured, err := namespaces.NewNamespacesClient(fixture.conn).EnsureNamespace(ctx, &namespaces.EnsureNamespaceRequest{EventStore: string(fixture.storeName), Namespace: namespace})
	if err != nil {
		t.Fatal(err)
	}
	if err := wire.CheckEnvelope(ensured); err != nil {
		t.Fatal(err)
	}
	store, err := client.EventStore(ctx, fixture.storeName, chronicle.WithNamespace(namespace))
	if err != nil {
		t.Fatal(err)
	}
	const source events.SourceID = "customer"
	value := CustomerRegistered{Name: "Ada"}
	log := store.EventLog()
	scope := eventsequences.WithScope(eventsequences.Scope{Expectation: eventsequences.NoMatchingEvent()})
	appendOnce := func(value CustomerRegistered) eventsequences.AppendOnceResult {
		t.Helper()
		result, err := log.AppendOnce(ctx, "k1", source, value, scope)
		if err != nil || result.Err() != nil {
			t.Fatalf("append once = %+v, %v; result error = %v", result, err, result.Err())
		}
		return result
	}
	first, replay := appendOnce(value), appendOnce(value)
	if first.Outcome != eventsequences.OutcomeCommitted || replay.Outcome != eventsequences.OutcomeAlreadyAppended || first.Position == nil || replay.Position == nil || *first.Position != *replay.Position {
		t.Fatalf("initial append = %+v; identical retry = %+v", first, replay)
	}
	conflict, err := log.AppendOnce(ctx, "k1", source, CustomerRegistered{Name: "Grace"}, scope)
	if err != nil || conflict.Disposition != eventsequences.Rejected || !errors.Is(conflict.Err(), eventsequences.ErrIdempotencyKeyConflict) {
		t.Fatalf("retry with different content = %+v, %v; result error = %v", conflict, err, conflict.Err())
	}
	history, err := log.ReadSource(ctx, source, eventsequences.SourceFilter{})
	if err != nil || len(history) != 1 || history[0].Context.SequenceNumber != *first.Position {
		t.Fatalf("history = %+v, %v", history, err)
	}
}
