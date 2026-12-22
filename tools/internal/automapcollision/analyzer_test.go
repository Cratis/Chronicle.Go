// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package automapcollision_test

import (
	"path/filepath"
	"slices"
	"testing"

	contracts "github.com/cratis/chronicle.go/contracts/projections"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/serialization"
	"github.com/cratis/chronicle.go/tools/internal/automapcollision"
	"github.com/cratis/chronicle.go/tools/testdata/collisionconsumer"
	"golang.org/x/tools/go/analysis/analysistest"
)

func TestAutoMapCollisionDiagnostics(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Setenv("GOTOOLCHAIN", "local")
	t.Setenv("GOPROXY", "off")
	t.Setenv("GOFLAGS", "")
	dir, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	results := analysistest.Run(t, dir, automapcollision.Analyzer, "./testdata/collisionconsumer")
	for _, result := range results {
		for _, diagnostic := range result.Action.Diagnostics {
			if diagnostic.Category != "CHR0025" || diagnostic.URL != "#CHR0025" || len(diagnostic.SuggestedFixes) != 0 {
				t.Errorf("expected CHR0025 category and URL, without a suggested edit: %+v", diagnostic)
			}
		}
	}
}

// The SDK emits explicit writes per event and leaves AutoMap to the kernel.
func TestRuntimeAutoMapCollisionWitness(t *testing.T) {
	created, err := events.Define[collisionconsumer.Created]()
	if err != nil {
		t.Fatal(err)
	}
	updated, err := events.Define[collisionconsumer.Updated]()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := serialization.FieldAt(updated.Descriptor().Fields(), "name"); !ok {
		t.Fatal("updating event is missing its case-insensitive source field")
	}
	catalog, err := events.NewCatalog(created.Descriptor(), updated.Descriptor())
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		declare func() (projections.Declaration, error)
		fenced  bool
	}{
		{"collision", collisionconsumer.Collision, false},
		{"fenced", collisionconsumer.Fenced, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			declaration, err := test.declare()
			if err != nil {
				t.Fatal(err)
			}
			definition, err := projections.Compile(declaration, catalog)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := serialization.FieldAt(definition.Model().Fields(), "Name"); !ok {
				t.Fatal("model schema is missing the target field")
			}
			wire := definition.KernelDefinition()
			if wire.AutoMap != contracts.AutoMap_Enabled || slices.Contains(wire.NoAutoMapProperties, "Name") != test.fenced || len(wire.From) != 2 {
				t.Fatalf("unexpected cross-event AutoMap definition: %v", wire)
			}
			from := map[string]map[string]string{}
			for _, subscription := range wire.From {
				from[subscription.Key.Id] = subscription.Value.Properties
			}
			if from[string(created.Descriptor().Ref().ID)]["Name"] != "Original" {
				t.Fatal("creating event does not explicitly map Name from Original")
			}
			if writes, ok := from[string(updated.Descriptor().Ref().ID)]; !ok || len(writes) != 0 {
				t.Fatalf("updating event must subscribe without explicit writes: %v", from)
			}
		})
	}
}
