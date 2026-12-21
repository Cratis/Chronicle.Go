// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package eventnullability_test

import (
	"encoding/json"
	"maps"
	"path/filepath"
	"slices"
	"testing"

	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/tools/internal/eventnullability"
	"github.com/cratis/chronicle.go/tools/testdata/eventnullabilityconsumer"
	"golang.org/x/tools/go/analysis/analysistest"
)

func TestNullableEventFieldDiagnostics(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Setenv("GOTOOLCHAIN", "local")
	t.Setenv("GOPROXY", "off")
	t.Setenv("GOFLAGS", "")
	dir, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	results := analysistest.Run(t, dir, eventnullability.Analyzer, "./testdata/eventnullabilityconsumer")
	if len(results) != 1 {
		t.Fatal("expected one analyzed consumer package")
	}
	assertRanges(t, results[0])
}

func assertRanges(t *testing.T, result *analysistest.Result) {
	t.Helper()
	type highlight struct {
		file, code                string
		line, start, endLine, end int
	}
	want := map[highlight]int{
		{"nullable.go", "CHR0012", 12, 2, 12, 9}: 1,
		{"nullable.go", "CHR0012", 16, 2, 16, 7}: 1,
	}
	got := make(map[highlight]int)
	for _, diagnostic := range result.Action.Diagnostics {
		start := result.Pass.Fset.Position(diagnostic.Pos)
		end := result.Pass.Fset.Position(diagnostic.End)
		got[highlight{filepath.Base(start.Filename), diagnostic.Category, start.Line, start.Column, end.Line, end.Column}]++
	}
	if !maps.Equal(got, want) {
		t.Errorf("diagnostic ranges = %v, want %v", got, want)
	}
}

func TestRuntimeNullabilityWitness(t *testing.T) {
	registered, err := eventnullabilityconsumer.Register()
	if err != nil {
		t.Fatal(err)
	}
	defined, err := eventnullabilityconsumer.Define()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name       string
		descriptor events.Descriptor
		event      any
	}{
		{"comment", registered.Descriptor(), eventnullabilityconsumer.Registered{}},
		{"Count", defined.Descriptor(), eventnullabilityconsumer.Defined{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertNullableSchema(t, tc.descriptor, tc.name)
			if _, present := marshalFields(t, tc.descriptor, tc.event)[tc.name]; present {
				t.Errorf("nil %s was not omitted from the payload", tc.name)
			}
		})
	}
}

func assertNullableSchema(t *testing.T, descriptor events.Descriptor, name string) {
	t.Helper()
	var schema struct {
		Properties map[string]struct{ Type []string }
		Required   []string
	}
	if err := json.Unmarshal([]byte(descriptor.Schema()), &schema); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(schema.Properties[name].Type, "null") || slices.Contains(schema.Required, name) {
		t.Errorf("schema does not mark %s as nullable and optional", name)
	}
}

func TestRuntimeExplicitOmissionWitness(t *testing.T) {
	declaration, err := events.Define[eventnullabilityconsumer.ExplicitlyOptional]()
	if err != nil {
		t.Fatal(err)
	}
	payload := marshalFields(t, declaration.Descriptor(), eventnullabilityconsumer.ExplicitlyOptional{})
	if len(payload) != 1 {
		t.Errorf("got %d JSON properties, want only Value", len(payload))
	}
	if got := string(payload["Value"]); got != "0" {
		t.Errorf("Value = %q, want JSON zero", got)
	}
}

func marshalFields(t *testing.T, descriptor events.Descriptor, event any) map[string]json.RawMessage {
	t.Helper()
	encoded, err := descriptor.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &payload); err != nil {
		t.Fatal(err)
	}
	return payload
}
