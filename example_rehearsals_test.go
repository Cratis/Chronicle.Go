// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/branches"
	branchcontracts "github.com/cratis/chronicle.go/contracts/branches"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/reactors"
	"github.com/google/uuid"
)

// rehearsals-register-rehearsal:start
func registerRehearsals(ctx context.Context, store *chronicle.EventStore) error {
	return store.Branches().RegisterRehearsal(ctx, "Staging", false)
}

// rehearsals-register-rehearsal:end

// rehearsals-start-branch:start
func startSimulation(ctx context.Context, store *chronicle.EventStore, simulationID uuid.UUID) (*chronicle.Branch, error) {
	lease := branches.Lease{Duration: 48 * time.Hour, GracePeriod: 7 * 24 * time.Hour}
	return store.Branches().Start(ctx, "Simulation", branches.IDFromUUID(simulationID), lease, "what-if")
}

func keepSimulationAlive(ctx context.Context, store *chronicle.EventStore, simulationID uuid.UUID) error {
	branch, found, err := store.Branches().Get(ctx, "Simulation", branches.IDFromUUID(simulationID))
	if err != nil || !found {
		return err
	}
	switch branch.Status() {
	case branches.Active, branches.Expiring, branches.Expired:
		_, err = branch.Renew(ctx)
	}
	return err
}

// rehearsals-start-branch:end

// rehearsals-work-in-branch:start
// SimulatedPriceChanged is appended to a simulation, never to production.
type SimulatedPriceChanged struct {
	Price float64 `json:"price"`
}

func simulatePrice(ctx context.Context, store *chronicle.EventStore, simulationID uuid.UUID, productID events.SourceID, price float64) (*chronicle.Branch, error) {
	lease := branches.Lease{Duration: 4 * time.Hour, GracePeriod: 24 * time.Hour}
	branch, err := store.Branches().Start(ctx, "Simulation", branches.IDFromUUID(simulationID), lease, "pricing")
	if err != nil {
		return nil, err
	}
	simulation, err := branch.EventStore(ctx)
	if err != nil {
		return nil, err
	}
	result, err := simulation.EventLog().Append(ctx, productID, SimulatedPriceChanged{Price: price})
	if err != nil {
		return nil, err
	}
	return branch, result.Err()
}

// rehearsals-work-in-branch:end

// rehearsals-reactor-in-branch:start
// QuoteRequested asks for a quote.
type QuoteRequested struct {
	Amount float64 `json:"amount"`
}

func registerQuoteCalculator(registry *chronicle.Registry) error {
	return chronicle.RegisterReactorHandler(registry, "quote-calculator",
		func(ctx context.Context, event QuoteRequested) error {
			return nil
		},
		reactors.RunsInBranch("Simulation"))
}

// rehearsals-reactor-in-branch:end

// rehearsals-merge:start
func acceptSimulation(ctx context.Context, store *chronicle.EventStore, simulationID uuid.UUID, accepted []events.SequenceNumber) error {
	branch, found, err := store.Branches().Get(ctx, "Simulation", branches.IDFromUUID(simulationID))
	if err != nil {
		return err
	}
	if !found {
		return branches.ErrNotFound
	}
	_, err = branch.Merge(ctx, accepted...)
	return err
}

func promoteStaging(ctx context.Context, store *chronicle.EventStore) error {
	return store.Branches().MergeRehearsal(ctx, "Staging")
}

// rehearsals-merge:end

// rehearsals-event-context:start
func describe(eventContext events.Context) string {
	switch {
	case eventContext.Branch != nil:
		return fmt.Sprintf("branch %s/%s", eventContext.Branch.Name, eventContext.Branch.ID)
	case eventContext.Rehearsal != "":
		return "rehearsal " + string(eventContext.Rehearsal)
	default:
		return "production"
	}
}

// rehearsals-event-context:end

var rehearsalSnippets = []string{"register-rehearsal", "start-branch", "work-in-branch", "reactor-in-branch", "merge", "event-context"}

func TestRehearsalSnippetsMatchCompiledExamples(t *testing.T) {
	names := make([]string, len(rehearsalSnippets))
	for i, snippet := range rehearsalSnippets {
		names[i] = "rehearsals-" + snippet
		checkProjectionSnippets(t, "example_rehearsals_test.go", "Documentation/client-snippets/rehearsals/"+snippet+".md", names[i:i+1])
	}
	checkProjectionSnippets(t, "example_rehearsals_test.go", "Documentation/rehearsals.md", names)
}

func TestRehearsalExamplesWorkAgainstTheKernelContract(t *testing.T) {
	store, kernel := branchesFixture(t)
	ctx := testContext(t)
	simulationID := uuid.MustParse("6f1c2c9e-8d55-4c3e-9e43-1f0f5b7d2a10")
	if err := registerRehearsals(ctx, store); err != nil {
		t.Fatal(err)
	}
	if _, err := startSimulation(ctx, store, simulationID); err != nil {
		t.Fatal(err)
	}
	kernel.setStatus("Simulation", simulationID.String(), branchcontracts.BranchStatus_Expired)
	if err := keepSimulationAlive(ctx, store, simulationID); err != nil {
		t.Fatal(err)
	}
	if err := acceptSimulation(ctx, store, simulationID, []events.SequenceNumber{42}); err != nil {
		t.Fatal(err)
	}
	if err := promoteStaging(ctx, store); err != nil {
		t.Fatal(err)
	}
	if got := len(kernel.recorded()); got != 5 {
		t.Fatalf("%d kernel commands, want register, start, renew, merge and merge rehearsal", got)
	}
	if _, err := simulatePrice(ctx, store, uuid.New(), "product-1", 9.5); err != nil {
		t.Fatal(err)
	}
	if appended := kernel.appended(); len(appended) != 1 || appended[0].Namespace != "Default~main~abcdefghij" || appended[0].EventSourceId != "product-1" {
		t.Fatalf("appended = %v", appended)
	}
	if err := registerQuoteCalculator(chronicle.NewRegistry()); err != nil {
		t.Fatal(err)
	}
	for want, eventContext := range map[string]events.Context{
		"production":           {},
		"rehearsal Staging":    {Rehearsal: "Staging"},
		"branch Simulation/42": {Rehearsal: "Staging", Branch: &branches.Reference{Name: "Simulation", ID: "42"}},
	} {
		if got := describe(eventContext); got != want {
			t.Fatalf("describe = %q, want %q", got, want)
		}
	}
}
