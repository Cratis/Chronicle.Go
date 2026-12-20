// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package childcollectionautomap_test

import (
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	contracts "github.com/cratis/chronicle.go/contracts/projections"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/serialization"
	"github.com/cratis/chronicle.go/tools/internal/childcollectionautomap"
	"github.com/cratis/chronicle.go/tools/testdata/childcollectionconsumer"
	"golang.org/x/tools/go/analysis/analysistest"
)

func TestChildCollectionAutoMapDiagnostics(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Setenv("GOTOOLCHAIN", "local")
	t.Setenv("GOPROXY", "off")
	t.Setenv("GOFLAGS", "")
	dir, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	results := analysistest.Run(t, dir, childcollectionautomap.Analyzer, "./testdata/childcollectionconsumer")
	for _, result := range results {
		for _, diagnostic := range result.Action.Diagnostics {
			if diagnostic.Category != "CHR0030" || diagnostic.URL != "#CHR0030" || len(diagnostic.SuggestedFixes) != 0 {
				t.Errorf("expected CHR0030 category and URL, without a suggested edit: %+v", diagnostic)
			}
		}
	}
}

// Compile leaves an inherited AutoMap child without a source for Notes, or
// passes through the explicit bridge. The kernel owns name-based writes.
func TestRuntimeChildCollectionAutoMapWitness(t *testing.T) {
	event, err := events.Define[childcollectionconsumer.Added]()
	if err != nil {
		t.Fatal(err)
	}
	if slices.ContainsFunc(serialization.RootFields(event.Descriptor().Fields()), func(field serialization.Field) bool {
		return strings.EqualFold(field.Name, "Notes")
	}) {
		t.Fatal("child event unexpectedly has a Notes source")
	}
	catalog, err := events.NewCatalog(event.Descriptor())
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		declare func() (projections.Declaration, error)
		source  string
	}{
		{"unmapped", childcollectionconsumer.Missing, ""},
		{"explicit", childcollectionconsumer.Explicit, "Aliases"},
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
			collection, ok := serialization.FieldAt(definition.Model().Fields(), "lines")
			if notes, found := serialization.FieldAt(collection.Fields(), "Notes"); !ok || !found || notes.Type.Kind() != reflect.Slice {
				t.Fatal("model schema is missing the child Notes collection")
			}
			wire := definition.KernelDefinition()
			child := wire.Children["lines"]
			if wire.AutoMap != contracts.AutoMap_Enabled || child == nil || child.AutoMap != contracts.AutoMap_Inherit || len(child.From) != 1 {
				t.Fatalf("expected a single child subscription with inherited AutoMap: %v", wire)
			}
			from := child.From[0]
			if from.Key.Id != string(event.Descriptor().Ref().ID) || from.Value.Properties["Notes"] != test.source {
				t.Fatalf("child Notes source is not %q: %v", test.source, from)
			}
		})
	}
}
