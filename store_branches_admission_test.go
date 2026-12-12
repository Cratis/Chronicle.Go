// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"slices"
	"testing"

	"github.com/cratis/chronicle.go/branches"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/reactors"
	"github.com/cratis/chronicle.go/readmodels"
)

type quoteRequested struct{ Amount int }

func admissionPlan(t *testing.T, catalog *events.Catalog, id reactors.ID, options ...reactors.Option) *reactors.Plan {
	t.Helper()
	declaration, err := reactors.DefineHandler(id, func(context.Context, quoteRequested) error { return nil }, options...)
	if err != nil {
		t.Fatal(err)
	}
	models, err := readmodels.NewCatalog()
	if err != nil {
		t.Fatal(err)
	}
	plan, err := reactors.Compile(declaration, catalog, models, nil)
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

func TestReactorsRunInBranchesOnlyWhenTheyOptInForTheBranchName(t *testing.T) {
	event, err := events.Define[quoteRequested]()
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := events.NewCatalog(event.Descriptor())
	if err != nil {
		t.Fatal(err)
	}
	everywhere := admissionPlan(t, catalog, "everywhere")
	simulation := admissionPlan(t, catalog, "simulation", reactors.RunsInBranch("Other"), reactors.RunsInBranch("Simulation"))
	plans := []*reactors.Plan{everywhere, simulation}
	for _, tc := range []struct {
		name      string
		namespace Namespace
		branch    branches.Name
		want      []*reactors.Plan
	}{
		{"production", "Default", "", plans},
		{"rehearsal", "Default~staging", "", plans},
		{"branch opened through its handle", "Default~main~abcdefghij", "Simulation", []*reactors.Plan{simulation}},
		{"branch with another name", "Default~main~abcdefghij", "Pricing", []*reactors.Plan{}},
		{"branch names compare exactly", "Default~main~abcdefghij", "simulation", []*reactors.Plan{}},
		{"branch opened without its handle", "Default~staging~abcdefghij", "", []*reactors.Plan{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := admittedReactors(plans, tc.namespace, tc.branch); !slices.Equal(got, tc.want) {
				t.Fatalf("admitted %d of %d reactors", len(got), len(plans))
			}
		})
	}
}
