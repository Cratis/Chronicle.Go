// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen_test

import (
	"reflect"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/cratis/chronicle.go/reducers"
	"github.com/cratis/chronicle.go/tools/testdata/registrations"
)

const orderReducerID reducers.ID = "orders.reducer"

func TestGeneratedReducerPlansMatchManualRegistration(t *testing.T) {
	generated := generatedReducerPlans(t)
	if len(generated) != 2 {
		t.Errorf("generated %d reducer plans, want 2", len(generated))
	}
	convention := manualReducerPlans(t, false, "v1")
	explicit := manualReducerPlans(t, true, "v1")
	for id, want := range convention {
		want := reducerSignature(want)
		for _, tc := range []struct {
			name  string
			plans map[reducers.ID]*reducers.Plan
		}{
			{"generated", generated},
			{"explicit callbacks", explicit},
		} {
			got := tc.plans[id]
			if got == nil {
				t.Errorf("%s: missing plan %q", tc.name, id)
				continue
			}
			if signature := reducerSignature(got); !reflect.DeepEqual(signature, want) {
				t.Errorf("%s: plan %q = %+v, want %+v", tc.name, id, signature, want)
			}
		}
	}
}

func TestGeneratedReducerFingerprintIncludesVersion(t *testing.T) {
	generated := generatedReducerPlans(t)[orderReducerID]
	if generated == nil {
		t.Fatalf("missing generated plan %q", orderReducerID)
	}
	changed := manualReducerPlans(t, false, "v2")[orderReducerID]
	if generated.Fingerprint() == changed.Fingerprint() {
		t.Errorf("changing only the version did not change the fingerprint for %q", orderReducerID)
	}
}

func generatedReducerPlans(t *testing.T) map[reducers.ID]*reducers.Plan {
	t.Helper()
	registry := chronicle.NewRegistry()
	if _, err := registrations.RegisterChronicleArtifacts(registry); err != nil {
		t.Fatal(err)
	}
	return reducerPlans(t, registry)
}

func manualReducerPlans(t *testing.T, explicit bool, version string) map[reducers.ID]*reducers.Plan {
	t.Helper()
	registry := chronicle.NewRegistry()
	registerManually(t, registry)
	orders, err := chronicle.RegisterReadModel[registrations.OrderSummary](registry,
		readmodels.WithIdentifier("orders.summary"), readmodels.WithGeneration(2))
	if err != nil {
		t.Fatal(err)
	}
	payments, err := chronicle.RegisterReadModel[registrations.PaymentSummary](registry)
	if err != nil {
		t.Fatal(err)
	}
	if explicit {
		registerExplicitReducers(t, registry, orders, payments, version)
	} else {
		registerConventionReducers(t, registry, orders, payments, version)
	}
	return reducerPlans(t, registry)
}

func registerExplicitReducers(t *testing.T, registry *chronicle.Registry, orders readmodels.Model[registrations.OrderSummary], payments readmodels.Model[registrations.PaymentSummary], version string) {
	t.Helper()
	order, err := registrations.NewOrderReducer(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := chronicle.RegisterReducerHandlers(registry, orders, orderReducerID,
		[]reducers.Handler{reducers.On(order.Place)}, reducers.WithVersion(version)); err != nil {
		t.Fatal(err)
	}
	payment := registrations.NewPaymentReducer()
	typ := reflect.TypeFor[registrations.PaymentReducer]()
	id := reducers.ID(typ.PkgPath() + "." + typ.Name())
	if err := chronicle.RegisterReducerHandlers(registry, payments, id, []reducers.Handler{reducers.On(payment.Pay)}); err != nil {
		t.Fatal(err)
	}
}

func registerConventionReducers(t *testing.T, registry *chronicle.Registry, orders readmodels.Model[registrations.OrderSummary], payments readmodels.Model[registrations.PaymentSummary], version string) {
	t.Helper()
	if err := chronicle.RegisterReducer[*registrations.OrderReducer](registry, orders, registrations.NewOrderReducer,
		reducers.WithID(orderReducerID), reducers.WithVersion(version)); err != nil {
		t.Fatal(err)
	}
	if err := chronicle.RegisterReducer[registrations.PaymentReducer](registry, payments, registrations.NewPaymentReducer); err != nil {
		t.Fatal(err)
	}
}

func reducerPlans(t *testing.T, registry *chronicle.Registry) map[reducers.ID]*reducers.Plan {
	t.Helper()
	plans := make(map[reducers.ID]*reducers.Plan)
	for _, plan := range registryArtifacts(t, registry).Reducers {
		plans[plan.Identifier()] = plan
	}
	return plans
}

type reducerPlanSignature struct {
	id          reducers.ID
	modelID     readmodels.Identifier
	modelType   reflect.Type
	generation  readmodels.Generation
	schema      string
	events      []events.TypeRef
	fingerprint string
}

func reducerSignature(plan *reducers.Plan) reducerPlanSignature {
	model := plan.Model()
	return reducerPlanSignature{
		id: plan.Identifier(), modelID: model.Identifier(), modelType: model.GoType(),
		generation: model.Generation(), schema: model.Schema(), events: plan.EventTypes(), fingerprint: plan.Fingerprint(),
	}
}
