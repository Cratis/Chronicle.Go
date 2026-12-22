// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle_test

import (
	"encoding/json"
	"io"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/cratis/chronicle.go/contracts/eventtypes"
	"github.com/cratis/chronicle.go/internal/evolutionwitness"
	"google.golang.org/protobuf/proto"
)

func TestTwoGenerationRegistrationMatchesPackagedCSharpCapture(t *testing.T) {
	capture := evolutionwitness.Load(t, "serialization/testdata/evolution-witness/profile.json")
	registry, _ := evolutionwitness.Registry(t)
	requests := make(chan *eventtypes.RegisterEventTypesRequest, 1)
	client, _ := testClient(t, &fakeKernel{register: func(request *eventtypes.RegisterEventTypesRequest) { requests <- request }}, evolutionwitness.Options(registry)...)
	ctx := testContext(t)
	if _, err := client.EventStore(ctx, "evolution-witness"); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-requests:
		assertEvolutionRegistration(t, got, capture.Registration)
	case <-ctx.Done():
		t.Fatal("no Go event-type registration captured", ctx.Err())
	}
}

func assertEvolutionRegistration(t *testing.T, gotRequest, wantRequest *eventtypes.RegisterEventTypesRequest) {
	t.Helper()
	if gotRequest.DisableValidation || len(gotRequest.Types) != 1 {
		t.Fatalf("expected exactly one validated Go registration, got %v", gotRequest)
	}
	got, want := gotRequest.Types[0], wantRequest.Types[0]
	if got.GetType().GetGeneration() != 2 || len(got.Generations) != 2 || len(want.Generations) != 2 || len(got.Migrations) != 1 || len(want.Migrations) != 1 {
		t.Fatalf("expected two generations and an adjacent migration: Go=%v, C#=%v", got, want)
	}
	assertEvolutionSchema(t, got.Schema, want.Schema)
	got.Schema, want.Schema = "", ""
	requiredDefaults := [2][]string{{"/properties/label"}, {"/properties/name", "/properties/kind"}}
	for index, generation := range got.Generations {
		captured := want.Generations[index]
		if generation.Generation != uint32(index+1) {
			t.Fatalf("unexpected Go generation %d at index %d", generation.Generation, index)
		}
		assertEvolutionSchema(t, generation.Schema, captured.Schema)
		generation.Schema, captured.Schema = "", ""
		// This witness re-registers unchanged generations with no recorded defaults.
		// The kernel only uses this metadata for additions or existing recorded defaults.
		if len(generation.PropertyDefaults) != 0 || len(generation.PropertiesRequiringDefaults) != 0 ||
			len(captured.PropertyDefaults) != 1 || captured.PropertyDefaults["/properties/units"] != "0" ||
			!slices.Equal(captured.PropertiesRequiringDefaults, requiredDefaults[index]) {
			t.Fatalf("unexpected in-place default metadata for generation %d: Go=%v, C#=%v", generation.Generation, generation, captured)
		}
		captured.PropertyDefaults, captured.PropertiesRequiringDefaults = nil, nil
	}
	goMigration, csMigration := got.Migrations[0], want.Migrations[0]
	if goMigration.FromGeneration != 1 || goMigration.ToGeneration != 2 {
		t.Fatalf("expected migration from 1 to 2, got %v", goMigration)
	}
	assertEvolutionOperations(t, "upcast", goMigration.UpcastJmesPath, csMigration.UpcastJmesPath)
	assertEvolutionOperations(t, "downcast", goMigration.DowncastJmesPath, csMigration.DowncastJmesPath)
	goMigration.UpcastJmesPath, csMigration.UpcastJmesPath = "", ""
	goMigration.DowncastJmesPath, csMigration.DowncastJmesPath = "", ""
	if !proto.Equal(gotRequest, wantRequest) {
		t.Fatalf("remaining registration metadata differs: Go=%v, C#=%v", gotRequest, wantRequest)
	}
}

func assertEvolutionSchema(t *testing.T, gotSchema, wantSchema string) {
	t.Helper()
	decode := func(text string) map[string]any {
		var schema map[string]any
		if err := json.Unmarshal([]byte(text), &schema); err != nil {
			t.Fatal(err)
		}
		return schema
	}
	got, want := decode(gotSchema), decode(wantSchema)
	// Like the naming-record witness, admit only the known one-sided dialect marker.
	if got["$schema"] != "http://json-schema.org/draft-07/schema#" || want["$schema"] != nil {
		t.Fatalf("unexpected dialect markers: Go=%v, C#=%v", got["$schema"], want["$schema"])
	}
	delete(got, "$schema")
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("schema differs beyond the dialect marker: Go=%s, C#=%s", gotSchema, wantSchema)
	}
}

func assertEvolutionOperations(t *testing.T, direction, got, want string) {
	t.Helper()
	// The kernel executes operations in order. Compare JSON tokens, not maps.
	tokens := func(text string) []json.Token {
		decoder := json.NewDecoder(strings.NewReader(text))
		decoder.UseNumber()
		var result []json.Token
		for {
			token, err := decoder.Token()
			if err == io.EOF {
				return result
			}
			if err != nil {
				t.Fatal(err)
			}
			result = append(result, token)
		}
	}
	if !reflect.DeepEqual(tokens(got), tokens(want)) {
		t.Fatalf("%s operations differ: Go=%s, C#=%s", direction, got, want)
	}
}
