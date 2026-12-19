// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen_test

import (
	"reflect"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/reactors"
	"github.com/cratis/chronicle.go/tools/testdata/registrations"
)

func TestGeneratedReactorPlansMatchManualRegistration(t *testing.T) {
	const confirmID = "confirm-orders"
	typ := reflect.TypeFor[registrations.AuditPayments]()
	auditID := reactors.ID(typ.PkgPath() + "." + typ.Name())

	generated, convention, explicit := chronicle.NewRegistry(), chronicle.NewRegistry(), chronicle.NewRegistry()
	if _, err := registrations.RegisterChronicleArtifacts(generated); err != nil {
		t.Fatal(err)
	}
	registerManually(t, convention)
	if err := chronicle.RegisterReactor[*registrations.ConfirmOrders](convention, registrations.NewConfirmOrders, reactors.WithID(confirmID)); err != nil {
		t.Fatal(err)
	}
	if err := chronicle.RegisterReactor[registrations.AuditPayments](convention, registrations.NewAuditPayments); err != nil {
		t.Fatal(err)
	}
	registerManually(t, explicit)
	if err := chronicle.RegisterReactorHandlers(explicit, confirmID,
		[]reactors.Handler{reactors.Returning(registrations.NewConfirmOrders().Reserve)}); err != nil {
		t.Fatal(err)
	}
	if err := chronicle.RegisterReactorHandlers(explicit, auditID,
		[]reactors.Handler{reactors.On(registrations.NewAuditPayments().Audit)}); err != nil {
		t.Fatal(err)
	}

	want := reactorPlans(t, convention)
	for _, tc := range []struct {
		name     string
		registry *chronicle.Registry
	}{{"generated", generated}, {"explicit callbacks", explicit}} {
		if got := reactorPlans(t, tc.registry); !reflect.DeepEqual(got, want) {
			t.Errorf("%s plans = %+v, want %+v", tc.name, got, want)
		}
	}
}

type reactorPlanSignature struct {
	events  []events.TypeRef
	shadows []reactors.Shadow
}

func reactorPlans(t *testing.T, registry *chronicle.Registry) map[reactors.ID]reactorPlanSignature {
	t.Helper()
	plans := make(map[reactors.ID]reactorPlanSignature)
	for _, plan := range registryArtifacts(t, registry).Reactors {
		plans[plan.Identifier()] = reactorPlanSignature{plan.EventTypes(), plan.Shadows()}
	}
	return plans
}
