// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package modelmappingsource_test

import (
	"path/filepath"
	"testing"

	contracts "github.com/cratis/chronicle.go/contracts/projections"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/serialization"
	"github.com/cratis/chronicle.go/tools/internal/modelmappingsource"
	"github.com/cratis/chronicle.go/tools/testdata/modelmappingsourceconsumer"
	"golang.org/x/tools/go/analysis/analysistest"
)

func TestModelMappingSourceDiagnostics(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Setenv("GOTOOLCHAIN", "local")
	t.Setenv("GOPROXY", "off")
	t.Setenv("GOFLAGS", "")
	dir, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	results := analysistest.Run(t, dir, modelmappingsource.Analyzer, "./testdata/modelmappingsourceconsumer")
	for _, result := range results {
		for _, diagnostic := range result.Action.Diagnostics {
			if diagnostic.Category != "CHR0024" || diagnostic.URL != "#CHR0024" || len(diagnostic.SuggestedFixes) != 0 {
				t.Errorf("expected CHR0024 category and URL, without a suggested edit: %+v", diagnostic)
			}
		}
	}
}

// The tag subscribes to the mapped event, not every event with a binding.
func TestRuntimeModelMappingSourceWitness(t *testing.T) {
	changed, err := events.Define[modelmappingsourceconsumer.Changed]()
	if err != nil {
		t.Fatal(err)
	}
	unused, err := events.Define[modelmappingsourceconsumer.Unused]()
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := events.NewCatalog(changed.Descriptor(), unused.Descriptor())
	if err != nil {
		t.Fatal(err)
	}
	definition, err := projections.Compile(modelmappingsourceconsumer.TaggedSource(), catalog)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := serialization.FieldAt(definition.Model().Fields(), "missingName"); !ok {
		t.Fatal("expected the field with no source in the model schema")
	}
	wire := definition.KernelDefinition()
	if wire.AutoMap != contracts.AutoMap_Enabled || len(wire.From) != 1 || wire.From[0].Key.Id != string(changed.Descriptor().Ref().ID) {
		t.Fatalf("expected only Changed to participate in AutoMap: %v", wire)
	}
	if _, ok := wire.From[0].Value.Properties["missingName"]; ok {
		t.Fatal("unexpected explicit write for the field with no source")
	}
	if _, ok := serialization.FieldAt(changed.Descriptor().Fields(), "missingName"); ok {
		t.Fatal("unexpected AutoMap source in the only subscribed event")
	}
}
