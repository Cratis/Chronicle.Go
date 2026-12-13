//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/branches"
	contracts "github.com/cratis/chronicle.go/contracts/observation"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"github.com/google/uuid"
)

// TestKernelWorkInARehearsalAndABranch requires the CI-owned kernel. Kernels from
// 19.240.0 refuse to ensure a namespace containing '~', so opening the scoped
// store must not ensure its namespace (Chronicle#6756). Appends in the rehearsal
// and the branch are read back from their own store and stay out of production.
// Discarding the settled branch ends it.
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
	assertRehearsalOfOwnEventsOnly(t, fixture, rehearsal, "Staging")
	assertBranchOfOwnEventsOnly(t, fixture, simulation, branch.Reference())

	awaitBranchSettled(t, fixture, branch.Namespace())
	discarded, err := branch.Discard(fixture.ctx)
	if err != nil {
		fatalEnvelope(t, "discarding the branch", err)
	}
	if discarded.Status() != branches.Discarded {
		t.Fatalf("discarded branch status = %s", discarded.Status())
	}
}

// awaitBranchSettled waits until the branch's event-log statistics observer has
// handled the branch's events. Kernels 19.240.0 to at least 19.242.0 remove a
// branch's storage inside the branch catalog's turn, and removal deactivates the
// branch's projection observer subscribers. A subscriber that is still catching
// up waits on the catalog for fork points, so a discard sent then fails after the
// kernel's 30-second call timeout, although the branch ends up discarded.
func awaitBranchSettled(t *testing.T, fixture *kernelFixture, namespace chronicle.Namespace) {
	t.Helper()
	client := contracts.NewObserversClient(fixture.conn)
	request := &contracts.GetObserverInformationRequest{EventStore: string(fixture.storeName), Namespace: string(namespace), EventSequenceId: "event-log", ObserverId: eventLogStatisticsObservers[0]}
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		info, err := client.GetObserverInformation(fixture.ctx, request)
		if err != nil {
			t.Fatalf("branch observer state: %v", err)
		}
		tail := events.SequenceNumber(info.GetTailEventSequenceNumber())
		if info.GetIsSubscribed() && info.GetRunningState() == contracts.ObserverRunningState_Active &&
			tail.IsActualValue() && events.SequenceNumber(info.GetNextEventSequenceNumber()) > tail {
			return
		}
		select {
		case <-fixture.ctx.Done():
			t.Fatalf("branch observer did not settle: %v; last state: %v", fixture.ctx.Err(), info)
		case <-ticker.C:
		}
	}
}

func fatalEnvelope(t *testing.T, operation string, err error) {
	t.Helper()
	var envelope *chronicle.EnvelopeError
	if errors.As(err, &envelope) {
		t.Fatalf("%s: %v; exceptions: %v; validation: %v", operation, err, envelope.ExceptionMessages, envelope.ValidationResults)
	}
	t.Fatalf("%s: %v", operation, err)
}

// assertBranchOfOwnEventsOnly checks that the branch's own event carries the
// branch and the production event it reads over carries none. Kernels before
// 19.243.1 send no branch with an event (Chronicle#6814).
func assertBranchOfOwnEventsOnly(t *testing.T, fixture *kernelFixture, store *chronicle.EventStore, branch branches.Reference) {
	t.Helper()
	history, err := store.EventLog().ReadSource(fixture.ctx, events.SourceID("customer"), eventsequences.SourceFilter{})
	if err != nil || len(history) != 2 {
		t.Fatalf("reading namespace %q: %d events, %v", store.Namespace(), len(history), err)
	}
	if got := history[0].Context.Branch; got != nil {
		t.Fatalf("production event read in the branch carries branch %+v", *got)
	}
	got := history[1].Context.Branch
	if got == nil || got.Name != branch.Name || !strings.EqualFold(string(got.ID), string(branch.ID)) {
		t.Fatalf("branch event carries branch %+v, want %+v", got, branch)
	}
}

// assertRehearsalOfOwnEventsOnly checks that the rehearsal's own event carries
// the rehearsal and the production event it reads over carries none. The kernel
// sends the rehearsal's physical, lowercased name.
func assertRehearsalOfOwnEventsOnly(t *testing.T, fixture *kernelFixture, store *chronicle.EventStore, rehearsal branches.RehearsalName) {
	t.Helper()
	history, err := store.EventLog().ReadSource(fixture.ctx, events.SourceID("customer"), eventsequences.SourceFilter{})
	if err != nil || len(history) != 2 {
		t.Fatalf("reading namespace %q: %d events, %v", store.Namespace(), len(history), err)
	}
	if got := history[0].Context.Rehearsal; got != "" {
		t.Fatalf("production event read in the rehearsal carries rehearsal %q", got)
	}
	if got := history[1].Context.Rehearsal; !got.Equal(rehearsal) {
		t.Fatalf("rehearsal event carries rehearsal %q, want %q", got, rehearsal)
	}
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
