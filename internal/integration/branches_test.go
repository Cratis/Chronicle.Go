//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/branches"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"github.com/google/uuid"
)

// TestKernelWorkInARehearsalAndABranch requires the CI-owned kernel. Kernels from
// 19.240.0 refuse to ensure a namespace containing '~', so opening the scoped
// store must not ensure its namespace (Chronicle#6756). Appends in the rehearsal
// and the branch are read back from their own store and stay out of production.
func TestKernelWorkInARehearsalAndABranch(t *testing.T) {
	fixture := newKernelFixture(t)
	// The kernel keeps a scope in the MongoDB database
	// '{store}+es+{namespace}~{suffix}', limited to 63 bytes, so the fixture's
	// long store name would not fit a branch.
	fixture.storeName = chronicle.StoreName("go-scopes-" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12])
	client := fixture.client(integrationRegistry[CustomerRegistered](t))
	production, err := client.EventStore(fixture.ctx, fixture.storeName)
	if err != nil {
		t.Fatal(err)
	}
	appendSuccessfully(t, fixture.ctx, production, "customer", CustomerRegistered{Name: "production"})

	if err = production.Branches().RegisterRehearsal(fixture.ctx, "Staging", false); err != nil {
		fatalEnvelope(t, "registering the rehearsal", err)
	}
	rehearsal, err := production.Branches().ForRehearsal(fixture.ctx, "Staging")
	if err != nil {
		t.Fatalf("opening the rehearsal: %v", err)
	}
	if rehearsal.Namespace() != "Default~staging" {
		t.Fatalf("rehearsal namespace = %q", rehearsal.Namespace())
	}
	appendSuccessfully(t, fixture.ctx, rehearsal, "customer", CustomerRegistered{Name: "rehearsal"})

	lease := branches.Lease{Duration: time.Hour, GracePeriod: time.Hour}
	branch, err := production.Branches().Start(fixture.ctx, "Simulation", branches.IDFromUUID(uuid.New()), lease)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		// The test context is canceled before cleanup; keep its credentials.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(fixture.ctx), 10*time.Second)
		defer cancel()
		if _, err := branch.Discard(ctx); err != nil {
			t.Error(err)
		}
	})
	simulation, err := branch.EventStore(fixture.ctx)
	if err != nil {
		t.Fatalf("opening the branch: %v", err)
	}
	if simulation.Namespace() != branch.Namespace() {
		t.Fatalf("branch store namespace = %q, want %q", simulation.Namespace(), branch.Namespace())
	}
	appendSuccessfully(t, fixture.ctx, simulation, "customer", CustomerRegistered{Name: "branch"})

	// A scope reads its own events over those of its origin.
	assertCustomerNames(t, fixture, rehearsal, "production", "rehearsal")
	assertCustomerNames(t, fixture, simulation, "production", "branch")
	assertCustomerNames(t, fixture, production, "production")
}

func fatalEnvelope(t *testing.T, operation string, err error) {
	t.Helper()
	var envelope *chronicle.EnvelopeError
	if errors.As(err, &envelope) {
		t.Fatalf("%s: %v; exceptions: %v; validation: %v", operation, err, envelope.ExceptionMessages, envelope.ValidationResults)
	}
	t.Fatalf("%s: %v", operation, err)
}

func assertCustomerNames(t *testing.T, fixture *kernelFixture, store *chronicle.EventStore, want ...string) {
	t.Helper()
	history, err := store.EventLog().ReadSource(fixture.ctx, events.SourceID("customer"), eventsequences.SourceFilter{})
	if err != nil {
		t.Fatalf("reading namespace %q: %v", store.Namespace(), err)
	}
	got := make([]string, len(history))
	for i, appended := range history {
		var customer CustomerRegistered
		if err := json.Unmarshal(appended.Content, &customer); err != nil {
			t.Fatal(err)
		}
		got[i] = customer.Name
	}
	if !slices.Equal(got, want) {
		t.Fatalf("namespace %q holds %v, want %v", store.Namespace(), got, want)
	}
}
