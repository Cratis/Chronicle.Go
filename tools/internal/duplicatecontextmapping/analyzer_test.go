// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package duplicatecontextmapping_test

import (
	"path/filepath"
	"testing"

	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/cratis/chronicle.go/tools/internal/duplicatecontextmapping"
	"github.com/cratis/chronicle.go/tools/testdata/contextmappingconsumer"
	"golang.org/x/tools/go/analysis/analysistest"
)

func TestDuplicateContextMappingDiagnostics(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Setenv("GOTOOLCHAIN", "local")
	t.Setenv("GOPROXY", "off")
	t.Setenv("GOFLAGS", "")
	dir, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	results := analysistest.Run(t, dir, duplicatecontextmapping.Analyzer, "./testdata/contextmappingconsumer")
	for _, result := range results {
		for _, diagnostic := range result.Action.Diagnostics {
			if diagnostic.Category != "CHR0040" || diagnostic.URL != "#CHR0040" || len(diagnostic.SuggestedFixes) != 0 {
				t.Errorf("expected CHR0040 category and URL, without a suggested edit: %+v", diagnostic)
			}
		}
	}
}

func TestRuntimeDuplicateContextMappingWitness(t *testing.T) {
	event, err := events.Define[contextmappingconsumer.Changed]()
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := events.NewCatalog(event.Descriptor())
	if err != nil {
		t.Fatal(err)
	}
	model, err := readmodels.Define[contextmappingconsumer.Duplicate]()
	if err != nil {
		t.Fatal(err)
	}
	definition, err := projections.Compile(projections.ModelBound(model), catalog)
	if err != nil {
		t.Fatal(err)
	}
	from := definition.KernelDefinition().From
	if len(from) != 1 || from[0].Value.Properties["Source"] != "$eventContext(eventSourceId)" {
		t.Fatalf("expected only the last context mapping in the event's definition: %v", from)
	}
}
