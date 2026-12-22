// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package serialization_test

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"
)

type NamingRecordDetail struct {
	URLValue    string
	DisplayName string
}

type ExplicitNamingRecordDetail struct {
	URLValue    string `json:"uri"`
	DisplayName string `json:"display_name"`
}

func TestRecordNamingMatchesPackagedCSharpCapture(t *testing.T) {
	data, err := os.ReadFile("testdata/naming-records/profile.json")
	if err != nil {
		t.Fatal(err)
	}
	var capture struct{ Profiles []namingCaptureProfile }
	if err := json.Unmarshal(data, &capture); err != nil {
		t.Fatal(err)
	}
	seen := make(map[[2]string]bool)
	for _, profile := range capture.Profiles {
		key := [2]string{profile.Policy, profile.DeclaredType}
		if seen[key] {
			t.Fatalf("duplicate profile %v", key)
		}
		seen[key] = true
		t.Run(profile.Policy+"/"+profile.DeclaredType, func(t *testing.T) {
			t.Parallel()
			value, nestedName, nestedTitle := namingRecordValue(t, profile)
			policy := namingCapturePolicy(t, profile.Policy)
			for _, boundary := range namingCaptureBoundaries(profile) {
				t.Run(boundary.name, func(t *testing.T) {
					plan, err := boundary.compile(reflect.TypeOf(value), policy)
					if err != nil {
						t.Fatal(err)
					}
					payload, err := plan.Marshal(value)
					if err != nil {
						t.Fatal(err)
					}
					if !reflect.DeepEqual(namingJSON(t, payload), namingJSON(t, profile.Payload)) {
						t.Fatalf("payload: Go=%s, C#=%s", payload, profile.Payload)
					}
					assertNamingRecordSchema(t, plan.Schema(), boundary.schema, nestedName, nestedTitle)
				})
			}
		})
	}
	for _, policy := range []string{"DefaultNamingPolicy", "CamelCaseNamingPolicy"} {
		for _, name := range []string{"NamingRecord", "ExplicitNamingRecord"} {
			if !seen[[2]string{policy, name}] {
				t.Errorf("missing profile %s/%s", policy, name)
			}
		}
	}
}

func namingRecordValue(t *testing.T, profile namingCaptureProfile) (any, string, string) {
	t.Helper()
	switch profile.DeclaredType {
	case "ExplicitNamingRecord":
		type ExplicitNamingRecord struct {
			URLValue string                     `json:"url_value"`
			ID       string                     `json:"Id"`
			Details  ExplicitNamingRecordDetail `json:"details"`
		}
		return ExplicitNamingRecord{"https://example.test/tagged", "csharp-tagged", ExplicitNamingRecordDetail{"https://example.test/detail", "Tagged value"}}, "details", "ExplicitNamingRecordDetail"
	case "NamingRecord":
		details := NamingRecordDetail{"https://example.test/nested", "Nested value"}
		if profile.Policy == "CamelCaseNamingPolicy" {
			type NamingRecord struct {
				URLValue string
				ID       string `json:"id"`
				Details  NamingRecordDetail
			}
			return NamingRecord{"https://example.test/record", "csharp-record", details}, "details", "NamingRecordDetail"
		}
		type NamingRecord struct {
			URLValue string
			ID       string `json:"Id"`
			Details  NamingRecordDetail
		}
		return NamingRecord{"https://example.test/record", "csharp-record", details}, "Details", "NamingRecordDetail"
	default:
		t.Fatalf("unknown captured record %q", profile.DeclaredType)
		return nil, "", ""
	}
}

func assertNamingRecordSchema(t *testing.T, goSchema string, csSchema json.RawMessage, nestedName, nestedTitle string) {
	t.Helper()
	got := namingJSON(t, []byte(goSchema)).(map[string]any)
	want := namingJSON(t, csSchema).(map[string]any)
	// The kernel accepts a one-sided root dialect marker and ignores schema title annotations.
	assertOneSidedSchemaMember(t, "/$schema", got, want, "$schema", "http://json-schema.org/draft-07/schema#")
	goNested := namingRecordNestedSchema(t, got, nestedName)
	csNested := namingRecordNestedSchema(t, want, nestedName)
	assertOneSidedSchemaMember(t, "/properties/"+nestedName+"/title", csNested, goNested, "title", nestedTitle)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("schema beyond the two allowed differences: Go=%s, C#=%s", goSchema, csSchema)
	}
}

func namingRecordNestedSchema(t *testing.T, schema map[string]any, name string) map[string]any {
	t.Helper()
	properties, _ := schema["properties"].(map[string]any)
	nested, ok := properties[name].(map[string]any)
	if !ok {
		t.Fatalf("missing nested schema at /properties/%s: %v", name, schema)
	}
	return nested
}

func assertOneSidedSchemaMember(t *testing.T, pointer string, owner, other map[string]any, key, value string) {
	t.Helper()
	if actual := owner[key]; actual != value {
		t.Fatalf("%s: got %v, want %q", pointer, actual, value)
	}
	if actual, present := other[key]; present {
		t.Fatalf("%s: present on both clients (unexpected value %v)", pointer, actual)
	}
	delete(owner, key)
}
