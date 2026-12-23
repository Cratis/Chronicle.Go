// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package evolutionwitness shares a two-generation fixture between the wire and kernel tests.
package evolutionwitness

import (
	"encoding/json"
	"os"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/contracts/eventtypes"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/serialization"
	"google.golang.org/protobuf/encoding/protojson"
)

const EventID = "cross-client-units-recorded"

type UnitsRecordedV1 struct {
	Label string
	Units int32
}

type UnitsRecorded struct {
	Name  string
	Units int32
	Kind  string
}

type Capture struct {
	Registration *eventtypes.RegisterEventTypesRequest
	Generation1  json.RawMessage
	Generation2  json.RawMessage
}

func Load(t *testing.T, path string) Capture {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var captured struct {
		Registration json.RawMessage
		Payloads     struct{ Generation1, Generation2 json.RawMessage }
	}
	if err := json.Unmarshal(data, &captured); err != nil {
		t.Fatal(err)
	}
	request := new(eventtypes.RegisterEventTypesRequest)
	if err := protojson.Unmarshal(captured.Registration, request); err != nil {
		t.Fatal(err)
	}
	if request.DisableValidation || len(request.Types) != 1 || len(captured.Payloads.Generation1) == 0 || len(captured.Payloads.Generation2) == 0 {
		t.Fatal("expected one validated event type and both captured payloads")
	}
	return Capture{request, captured.Payloads.Generation1, captured.Payloads.Generation2}
}

func Registry(t *testing.T) (*chronicle.Registry, events.Type[UnitsRecorded]) {
	t.Helper()
	registry := chronicle.NewRegistry()
	current, err := chronicle.RegisterEvent[UnitsRecorded](registry, events.WithID(EventID), events.WithGeneration(2), events.WithPrivate())
	if err != nil {
		t.Fatal(err)
	}
	previous, err := chronicle.RegisterEventGeneration[UnitsRecordedV1](registry, current, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := chronicle.RegisterEventMigration(registry, current, previous, events.Migration[UnitsRecorded, UnitsRecordedV1]{
		Upcast: func(b *events.MigrationBuilder[UnitsRecorded, UnitsRecordedV1]) {
			b.RenamedFrom("Name", "Label").DefaultValue("Kind", "legacy")
		},
		Downcast: func(b *events.MigrationBuilder[UnitsRecordedV1, UnitsRecorded]) {
			b.RenamedFrom("Label", "Name")
		},
	}); err != nil {
		t.Fatal(err)
	}
	return registry, current
}

func Options(registry *chronicle.Registry) []chronicle.ClientOption {
	return []chronicle.ClientOption{
		chronicle.WithRegistry(registry),
		chronicle.WithEventTypeGenerationValidation(true),
		chronicle.WithNamingPolicy(serialization.CamelCase),
	}
}
