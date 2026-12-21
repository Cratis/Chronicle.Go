//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"context"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/constraints"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
)

func TestKernelRuntimeConstraintEnforcedAcrossReconnectAndNamespace(t *testing.T) {
	f := newKernelFixture(t)
	relay := runtimeReducerRelay(t, f.endpoint)
	registry := chronicle.NewRegistry()
	claimed := registerConstraintEvent[AddressClaimed](t, registry)
	released := registerConstraintEvent[AddressReleased](t, registry)
	startup := kernelRuntimeConstraint(t, constraints.UniqueValues("StartupTenant").On(claimed, "tenant"))
	if err := registry.AddConstraint(startup); err != nil {
		t.Fatal(err)
	}
	client := f.client(registry, chronicle.WithConnectionString("chronicle://"+relay.listener.Addr().String()))
	store, err := client.EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	if err = client.Ready(f.ctx); err != nil {
		t.Fatal(err)
	}

	// Register before the first append on this fresh store. A sequence with
	// history may refuse appends while the kernel rebuilds the new index.
	const message = "This email is already claimed."
	added := kernelRuntimeConstraint(t, constraints.UniqueValues("RuntimeEmail").On(claimed, "email").RemovedWith(released).WithMessage(message))
	result, err := store.RegisterConstraint(f.ctx, added)
	if err != nil || !result.Published || !result.Outcome.IsSuccess() {
		t.Fatalf("runtime constraint registration = %+v, %v", result, err)
	}

	requireConstraintCommit(t, appendRuntimeConstraintEvent(t, f.ctx, store.EventLog(), "owner", AddressClaimed{Tenant: "owner", Email: "fresh"}))
	requireRuntimeConstraintRejection(t, f.ctx, store.EventLog(), message)
	startupRejection := appendRuntimeConstraintEvent(t, f.ctx, store.EventLog(), "competitor", AddressClaimed{Tenant: "owner", Email: "another"})
	requireConstraintRejection(t, startupRejection, startup.Name())

	relay.cut()
	awaitRuntimeReducerReconnect(t, f.ctx, store, result.Outcome.Generation)
	requireRuntimeConstraintRejection(t, f.ctx, store.EventLog(), message)

	// The fixture store is fresh, so a short fixed name is unique; the kernel
	// keeps "<store>+es+<namespace>" within MongoDB's 63-byte database name limit.
	fresh, err := client.EventStore(f.ctx, f.storeName, chronicle.WithNamespace("other"))
	if err != nil {
		t.Fatal(err)
	}
	// The first append activates this sequence with the persisted definitions,
	// but does not inherit claims from the original namespace.
	requireConstraintCommit(t, appendRuntimeConstraintEvent(t, f.ctx, fresh.EventLog(), "owner", AddressClaimed{Tenant: "owner", Email: "fresh"}))
	requireRuntimeConstraintRejection(t, f.ctx, fresh.EventLog(), message)
}

func kernelRuntimeConstraint(t *testing.T, builder *constraints.Builder) constraints.Definition {
	t.Helper()
	definition, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	return definition
}

func requireRuntimeConstraintRejection(t *testing.T, ctx context.Context, sequence *eventsequences.Sequence, message string) {
	t.Helper()
	result := appendRuntimeConstraintEvent(t, ctx, sequence, events.SourceID("competitor"), AddressClaimed{Tenant: "competitor", Email: "fresh"})
	requireConstraintRejection(t, result, "RuntimeEmail")
	for _, violation := range result.ConstraintViolations {
		if violation.Message != message {
			t.Fatalf("constraint message = %q, want %q", violation.Message, message)
		}
	}
}

// One attempt only: retrying an index rebuild refusal would hide the distinction
// between registration acknowledgement and enforcement readiness.
func appendRuntimeConstraintEvent(t *testing.T, ctx context.Context, sequence *eventsequences.Sequence, source events.SourceID, value any) eventsequences.AppendResult {
	t.Helper()
	result, err := sequence.Append(ctx, source, value, eventsequences.WithScope(eventsequences.Scope{Expectation: eventsequences.NoCheck()}))
	if err != nil {
		t.Fatal(err)
	}
	return result
}
