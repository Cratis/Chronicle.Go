// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package redundantmapping_test

import (
	"path/filepath"
	"testing"

	contracts "github.com/cratis/chronicle.go/contracts/projections"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/serialization"
	"github.com/cratis/chronicle.go/tools/internal/redundantmapping"
	"github.com/cratis/chronicle.go/tools/testdata/mappingconsumer"
	"golang.org/x/tools/go/analysis/analysistest"
)

func TestRedundantMappingDiagnostics(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Setenv("GOTOOLCHAIN", "local")
	t.Setenv("GOPROXY", "off")
	t.Setenv("GOFLAGS", "")
	dir, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	results := analysistest.Run(t, dir, redundantmapping.Analyzer, "./testdata/mappingconsumer")
	for _, result := range results {
		for _, diagnostic := range result.Action.Diagnostics {
			if diagnostic.Category != "CHR0029" || diagnostic.URL != "#CHR0029" || len(diagnostic.SuggestedFixes) != 0 {
				t.Errorf("expected CHR0029 category and URL, without a suggested edit: %+v", diagnostic)
			}
		}
	}
}

// The pinned Go SDK emits subscriptions and schemas; the kernel executes AutoMap.
func TestRuntimeRedundantMappingWitness(t *testing.T) {
	event, err := events.Define[mappingconsumer.Renamed]()
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := events.NewCatalog(event.Descriptor())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := serialization.FieldAt(event.Descriptor().Fields(), "Name"); !ok {
		t.Fatal("event schema lacks the same-name source field")
	}
	for _, test := range []struct {
		name       string
		declare    func() (projections.Declaration, error)
		properties int
	}{
		{"explicit", mappingconsumer.Explicit, 1},
		{"automatic", mappingconsumer.Automatic, 0},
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
				t.Fatal("model schema lacks the same-name target field")
			}
			wire := definition.KernelDefinition()
			if wire.AutoMap != contracts.AutoMap_Enabled || len(wire.NoAutoMapProperties) != 0 || len(wire.From) != 1 {
				t.Fatalf("expected an unexcluded AutoMap subscription: %v", wire)
			}
			from := wire.From[0]
			ref := event.Descriptor().Ref()
			if from.Key.Id != string(ref.ID) || from.Key.Generation != uint32(ref.Generation) || len(from.Value.Properties) != test.properties ||
				test.properties == 1 && from.Value.Properties["Name"] != "Name" {
				t.Fatalf("unexpected subscription: %v", from)
			}
		})
	}
}
