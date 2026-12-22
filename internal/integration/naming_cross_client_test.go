//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/contracts/eventstores"
	"github.com/cratis/chronicle.go/contracts/eventtypes"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/wire"
	"github.com/cratis/chronicle.go/serialization"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const namingProbeEventID = "cross-client-naming-probe"

type NamingEvent struct {
	URLValue string
	ID       string
	Person   string
	Nested   NamingDetail
}

type NamingDetail struct {
	URLValue string
	Person   string
}

type ExplicitEvent struct {
	URLValue string         `json:"url_value"`
	ID       string         `json:"Id"`
	Nested   ExplicitDetail `json:"details"`
}

type ExplicitDetail struct {
	URLValue string `json:"uri"`
	Person   string `json:"display_name"`
}

type namingProbeRegistration func(*kernelFixture) error

// TestKernelNamingCrossClientProbe reports registration outcomes, not parity.
func TestKernelNamingCrossClientProbe(t *testing.T) {
	capture := loadNamingProbeCapture(t)
	explicit := capture["DefaultNamingPolicy/ExplicitEvent"]
	for _, profile := range []struct {
		name     string
		captured string
		goClient namingProbeRegistration
	}{
		{"default", capture["DefaultNamingPolicy/NamingEvent"], goNamingProbe[NamingEvent](serialization.PreservePropertyNames)},
		{"camel-case", capture["CamelCaseNamingPolicy/NamingEvent"], goNamingProbe[NamingEvent](serialization.CamelCase)},
		{"explicit", explicit, goNamingProbe[ExplicitEvent](serialization.PreservePropertyNames)},
	} {
		if profile.captured == "" || profile.captured == "null" {
			t.Fatalf("missing event schema in naming capture for %s", profile.name)
		}
		captured := rawNamingProbe(profile.captured)
		for _, order := range []struct {
			name          string
			first, second namingProbeRegistration
		}{
			{"captured-first", captured, profile.goClient},
			{"go-first", profile.goClient, captured},
		} {
			name := profile.name + "/" + order.name
			t.Run(name, func(t *testing.T) {
				runNamingProbe(t, name, order.first, order.second)
			})
		}
	}

	for _, variant := range []string{"schema-marker", "required", "schema-marker-and-required", "title-control", "rename-control"} {
		name := "isolate/" + variant
		t.Run(name, func(t *testing.T) {
			incoming := namingProbeVariant(t, explicit, variant)
			runNamingProbe(t, name, rawNamingProbe(explicit), rawNamingProbe(incoming))
		})
	}
}

func loadNamingProbeCapture(t *testing.T) map[string]string {
	t.Helper()
	data, err := os.ReadFile("../../serialization/testdata/naming/profile.json")
	if err != nil {
		t.Fatal(err)
	}
	var capture struct {
		Profiles []struct {
			Policy       string
			DeclaredType string
			EventSchema  json.RawMessage
		}
	}
	if err := json.Unmarshal(data, &capture); err != nil {
		t.Fatal(err)
	}
	schemas := make(map[string]string, len(capture.Profiles))
	for _, profile := range capture.Profiles {
		schemas[profile.Policy+"/"+profile.DeclaredType] = string(profile.EventSchema)
	}
	return schemas
}

func namingProbeVariant(t *testing.T, captured, variant string) string {
	t.Helper()
	var schema map[string]any
	if err := json.Unmarshal([]byte(captured), &schema); err != nil {
		t.Fatal(err)
	}
	if variant == "schema-marker" || variant == "schema-marker-and-required" {
		schema["$schema"] = "http://json-schema.org/draft-07/schema#"
	}
	if variant == "required" || variant == "schema-marker-and-required" {
		properties, _ := schema["properties"].(map[string]any)
		details, ok := properties["details"].(map[string]any)
		if !ok {
			t.Fatal("missing details object in captured explicit schema")
		}
		schema["required"] = []string{"url_value", "Id", "details"}
		details["required"] = []string{"uri", "display_name"}
	}
	switch variant {
	case "title-control":
		schema["title"] = "TitleOnlyChange"
	case "rename-control":
		properties, _ := schema["properties"].(map[string]any)
		property, ok := properties["url_value"]
		if !ok {
			t.Fatal("missing url_value in captured explicit schema")
		}
		properties["renamed_url_value"] = property
		delete(properties, "url_value")
	}
	encoded, err := json.Marshal(schema)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}

func rawNamingProbe(schema string) namingProbeRegistration {
	return func(f *kernelFixture) error {
		response, err := eventtypes.NewEventTypesClient(f.conn).RegisterEventTypes(f.ctx, &eventtypes.RegisterEventTypesRequest{
			EventStore: string(f.storeName), DisableValidation: false,
			Types: []*eventtypes.EventTypeRegistration{{
				Type: &eventtypes.EventType{Id: namingProbeEventID, Generation: 1}, Schema: schema,
				Generations: []*eventtypes.EventTypeGenerationDefinition{{Generation: 1, Schema: schema}},
			}},
		})
		if err != nil {
			return err
		}
		return wire.CheckEnvelope(response)
	}
}

func goNamingProbe[T any](policy serialization.NamingPolicy) namingProbeRegistration {
	return func(f *kernelFixture) error {
		registry := integrationRegistry[T](f.t, events.WithID(namingProbeEventID), events.WithGeneration(1))
		client := f.client(registry, chronicle.WithNamingPolicy(policy), chronicle.WithEventTypeGenerationValidation(true))
		_, err := client.EventStore(f.ctx, f.storeName)
		return err
	}
}

func runNamingProbe(t *testing.T, name string, first, second namingProbeRegistration) {
	t.Helper()
	f := newKernelFixture(t)
	ensured, err := eventstores.NewEventStoresClient(f.conn).EnsureEventStore(f.ctx, &eventstores.EnsureEventStoreRequest{Name: string(f.storeName)})
	if err != nil {
		t.Fatal(err)
	}
	if err := wire.CheckEnvelope(ensured); err != nil {
		t.Fatal(err)
	}

	seedErr := first(f)
	before, err := readNamingProbeSchema(f)
	if err != nil {
		t.Fatalf("cannot read baseline schema: %v (initial registration: %s)", err, namingProbeDiagnostic(seedErr))
	}
	outcome := second(f)
	after, err := readNamingProbeSchema(f)
	if err != nil {
		t.Fatalf("cannot read schema after registration: %v (registration: %s)", err, namingProbeDiagnostic(outcome))
	}
	result := "accepted"
	if outcome != nil {
		var envelope *chronicle.EnvelopeError
		if errors.As(outcome, &envelope) && envelope.Authorized {
			result = "refused"
		} else {
			switch status.Code(outcome) {
			case codes.InvalidArgument, codes.AlreadyExists, codes.FailedPrecondition:
				result = "refused"
			default:
				t.Fatalf("registration infrastructure failure: %s", namingProbeDiagnostic(outcome))
			}
		}
	}
	t.Logf("PROBE %s %s stored-changed=%t error=%.300s", name, result, !reflect.DeepEqual(before, after), namingProbeDiagnostic(outcome))
}

func readNamingProbeSchema(f *kernelFixture) (any, error) {
	response, err := eventtypes.NewEventTypesClient(f.conn).AllEventTypeGenerations(f.ctx, &eventtypes.AllEventTypeGenerationsRequest{
		EventStore: string(f.storeName), EventTypeId: namingProbeEventID,
	})
	if err != nil {
		return nil, err
	}
	if err := wire.CheckEnvelope(response); err != nil {
		return nil, err
	}
	for _, generation := range response.GetData() {
		if generation.GetType().GetGeneration() == 1 {
			var schema map[string]any
			if err := json.Unmarshal([]byte(generation.GetSchema()), &schema); err != nil {
				return nil, err
			}
			if schema != nil {
				return schema, nil
			}
		}
	}
	return nil, fmt.Errorf("missing generation 1 schema for %s", namingProbeEventID)
}

func namingProbeDiagnostic(err error) string {
	if err == nil {
		return ""
	}
	message := err.Error()
	var envelope *chronicle.EnvelopeError
	if errors.As(err, &envelope) && envelope.Authorized {
		if len(envelope.ExceptionMessages) != 0 {
			message = strings.Join(envelope.ExceptionMessages, "; ")
		} else if len(envelope.ValidationResults) != 0 {
			message = envelope.ValidationResults[0].Message
		}
	}
	return strings.Join(strings.Fields(message), " ")
}
