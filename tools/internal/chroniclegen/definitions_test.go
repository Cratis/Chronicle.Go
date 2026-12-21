// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen_test

import (
	"context"
	"reflect"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/constraints"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/services"
	"github.com/cratis/chronicle.go/tools/internal/chroniclegen"
	"github.com/cratis/chronicle.go/tools/testdata/registrations/definitions"
	"github.com/cratis/fundamentals.go/dependencyinjection"
	"github.com/cratis/fundamentals.go/dependencyinjection/container"
)

func TestGeneratedDefinitionFactoriesMatchManualRegistration(t *testing.T) {
	offlineGo(t)
	generate(t, chroniclegen.Config{Dir: toolsDir, Patterns: []string{registrationFixture + "/definitions"}, Check: true})

	generated, manual := chronicle.NewRegistry(), chronicle.NewRegistry()
	handles, err := definitions.RegisterChronicleArtifacts(generated)
	if err != nil {
		t.Fatal(err)
	}
	got := prepareDefinitions(t, generated, definitions.Handles{
		Model: handles.AccountView, Current: handles.AccountOpened, Previous: handles.LegacyAccountOpened,
	})
	want := prepareDefinitions(t, manual, registerDefinitionsManually(t, manual))

	if a, b := projectionHash(t, got.Projections), projectionHash(t, want.Projections); a != b {
		t.Errorf("generated projection hash = %x, manual projection hash = %x", a, b)
	}
	if a, b := constraintPlans(got.Constraints), constraintPlans(want.Constraints); len(a) != 2 || !reflect.DeepEqual(a, b) {
		t.Errorf("generated constraints = %+v, manual constraints = %+v", a, b)
	}
	if a, b := got.Events.Migrations(), want.Events.Migrations(); len(a) != 1 || !reflect.DeepEqual(a, b) {
		t.Errorf("generated migrations = %+v, manual migrations = %+v", a, b)
	}
}

func registerDefinitionsManually(t *testing.T, registry *chronicle.Registry) definitions.Handles {
	t.Helper()
	current, err := chronicle.RegisterEvent[definitions.AccountOpened](registry, events.WithGeneration(2))
	if err != nil {
		t.Fatal(err)
	}
	previous, err := chronicle.RegisterEventGeneration[definitions.LegacyAccountOpened](registry, current, 1)
	if err != nil {
		t.Fatal(err)
	}
	model, err := chronicle.RegisterReadModel[definitions.AccountView](registry)
	if err != nil {
		t.Fatal(err)
	}
	if err := chronicle.RegisterProjectionFactory(registry, "accounts", model.Descriptor(), definitions.NewSettings, definitions.DefineProjection); err != nil {
		t.Fatal(err)
	}
	if err := chronicle.RegisterConstraintFactory(registry, []string{"account-number", "account-opened"}, definitions.NewSettings, definitions.DefineConstraints); err != nil {
		t.Fatal(err)
	}
	if err := chronicle.RegisterEventMigrationFactory(registry, current.Descriptor(), previous.Descriptor(), definitions.NewSettings, definitions.DefineMigration); err != nil {
		t.Fatal(err)
	}
	return definitions.Handles{Model: model, Current: current, Previous: previous}
}

func prepareDefinitions(t *testing.T, registry *chronicle.Registry, handles definitions.Handles) chronicle.Artifacts {
	t.Helper()
	var bindings container.Registry
	if err := dependencyinjection.BindValue(&bindings, handles); err != nil {
		t.Fatal(err)
	}
	provider, err := bindings.Build()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := provider.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return registryArtifacts(t, registry, services.WithServices(provider))
}

func projectionHash(t *testing.T, definitions []projections.Definition) [32]byte {
	t.Helper()
	if len(definitions) != 1 {
		t.Fatalf("got %d projections, want one", len(definitions))
	}
	hash, err := definitions[0].Hash()
	if err != nil {
		t.Fatal(err)
	}
	return hash
}

type constraintPlan struct {
	kind       constraints.Type
	events     []events.TypeRef
	properties [][]string
}

func constraintPlans(definitions []constraints.Definition) map[string]constraintPlan {
	plans := make(map[string]constraintPlan, len(definitions))
	for _, definition := range definitions {
		plan := constraintPlan{kind: definition.Kind()}
		for _, event := range definition.EventTypes() {
			plan.events = append(plan.events, event.Ref())
		}
		for _, field := range definition.Fields() {
			plan.properties = append(plan.properties, field.Properties)
		}
		plans[definition.Name()] = plan
	}
	return plans
}
