// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package readmodels_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	contracts "github.com/cratis/chronicle.go/contracts/readmodels"
	"github.com/cratis/chronicle.go/readmodels"
)

func externalPerson(t *testing.T, options ...readmodels.ModelOption) readmodels.Model[Person] {
	t.Helper()
	return person(t, append([]readmodels.ModelOption{readmodels.WithExternalServiceSink("Customers", "PutCustomer", "GetCustomer")}, options...)...)
}

func TestExternalServiceSinkNamesTheServiceAndOperations(t *testing.T) {
	d := externalPerson(t, readmodels.WithObserver(readmodels.Reducer, "r")).Descriptor()
	if d.Sink().Type != readmodels.ExternalService || d.Sink().ConfigurationID != "00000000-0000-0000-0000-000000000000" {
		t.Fatalf("sink: %+v", d.Sink())
	}
	sink, ok := d.ExternalServiceSink()
	want := readmodels.ExternalServiceSink{Service: "Customers", Upsert: "PutCustomer", Read: "GetCustomer", Replay: readmodels.ReplayDerived}
	if !ok || sink != want || !d.Replayable() {
		t.Fatalf("sink %+v ok %v replayable %v", sink, ok, d.Replayable())
	}
	if _, ok := person(t).Descriptor().ExternalServiceSink(); ok || !person(t).Descriptor().Replayable() {
		t.Fatal("a MongoDB model reports an external service or is not replayable")
	}
}

func TestExternalServiceSinkCarriesRemoveAndReplay(t *testing.T) {
	d := externalPerson(t, readmodels.WithExternalServiceSink("Customers", "Put", "Get", readmodels.WithRemoveOperation("Delete"), readmodels.DisallowReplay())).Descriptor()
	sink, _ := d.ExternalServiceSink()
	if sink.Remove != "Delete" || sink.Replay != readmodels.ReplayDisallowed || d.Replayable() {
		t.Fatalf("sink %+v", sink)
	}
}

func TestExternalServiceSinkReplayIsDerivedUnlessStated(t *testing.T) {
	for name, tc := range map[string]struct {
		options    []readmodels.ExternalServiceSinkOption
		replay     readmodels.ExternalServiceReplay
		replayable bool
	}{
		"not stated": {nil, readmodels.ReplayDerived, true},
		"allowed":    {[]readmodels.ExternalServiceSinkOption{readmodels.AllowReplay()}, readmodels.ReplayAllowed, true},
		"disallowed": {[]readmodels.ExternalServiceSinkOption{readmodels.DisallowReplay()}, readmodels.ReplayDisallowed, false},
	} {
		t.Run(name, func(t *testing.T) {
			d := person(t, readmodels.WithExternalServiceSink("Customers", "Put", "Get", tc.options...)).Descriptor()
			sink, _ := d.ExternalServiceSink()
			if sink.Replay != tc.replay || d.Replayable() != tc.replayable {
				t.Fatalf("replay %v replayable %v", sink.Replay, d.Replayable())
			}
		})
	}
}

func TestExternalServiceSinkIsRefusedWhenIncomplete(t *testing.T) {
	for name, option := range map[string]readmodels.ModelOption{
		"service": readmodels.WithExternalServiceSink(" ", "Put", "Get"),
		"upsert":  readmodels.WithExternalServiceSink("Customers", "", "Get"),
		"read":    readmodels.WithExternalServiceSink("Customers", "Put", ""),
		"nil":     readmodels.WithExternalServiceSink("Customers", "Put", "Get", nil),
		"replay":  readmodels.WithExternalServiceSink("Customers", "Put", "Get", func(s *readmodels.ExternalServiceSink) { s.Replay = 9 }),
		"config":  readmodels.WithSink(readmodels.Sink{Type: readmodels.ExternalService, ConfigurationID: "00112233-4455-6677-8899-aabbccddeeff", ExternalService: readmodels.ExternalServiceSink{Service: "a", Upsert: "b", Read: "c"}}),
		"naked":   readmodels.WithSink(readmodels.Sink{Type: readmodels.ExternalService}),
		"mongo":   readmodels.WithSink(readmodels.Sink{Type: readmodels.MongoDB, ExternalService: readmodels.ExternalServiceSink{Service: "a"}}),
		"passive": readmodels.Passive(),
	} {
		t.Run(name, func(t *testing.T) {
			options := []readmodels.ModelOption{option}
			if name == "passive" {
				options = []readmodels.ModelOption{readmodels.WithExternalServiceSink("Customers", "Put", "Get"), option}
			}
			if _, err := readmodels.Define[Person](options...); !errors.Is(err, chronicle.ErrInvalidConfiguration) {
				t.Fatalf("expected ErrInvalidConfiguration, got %v", err)
			}
		})
	}
}

func TestExternalServiceSinkRefusesProtectedModels(t *testing.T) {
	if _, err := readmodels.Define[Person](readmodels.WithExternalServiceSink("Customers", "Put", "Get"), readmodels.WithPII("name")); !errors.Is(err, chronicle.ErrInvalidConfiguration) {
		t.Fatalf("expected ErrInvalidConfiguration, got %v", err)
	}
}

func TestDefaultSinkTypeDoesNotReplaceAnExternalServiceSink(t *testing.T) {
	d, err := externalPerson(t).Descriptor().WithDefaultSinkType(readmodels.SQL)
	if err != nil {
		t.Fatal(err)
	}
	if sink, ok := d.ExternalServiceSink(); !ok || sink.Service != "Customers" || d.Sink().Type != readmodels.ExternalService {
		t.Fatalf("sink lost: %+v", d.Sink())
	}
}

func TestExternalServiceModelsHaveNoCollectionWatchOrWindow(t *testing.T) {
	model := externalPerson(t)
	var calls atomic.Int32
	service, ctx := serviceFixture(t, &modelKernel{replay: func(context.Context, *contracts.GetAllInstancesRequest) (*contracts.GetAllInstancesResponse, error) {
		calls.Add(1)
		return nil, nil
	}}, model.Descriptor())
	if _, err := readmodels.For(service, model).GetAll(ctx, nil); !errors.Is(err, chronicle.ErrUnsupported) {
		t.Fatalf("GetAll: %v", err)
	}
	if _, err := readmodels.For(service, model).Watch(ctx); !errors.Is(err, chronicle.ErrUnsupported) {
		t.Fatalf("Watch: %v", err)
	}
	if _, err := readmodels.For(service, model).Materialized().GetInstances(ctx, &readmodels.Window{Take: 1}); !errors.Is(err, chronicle.ErrUnsupported) {
		t.Fatalf("GetInstances: %v", err)
	}
	if calls.Load() != 0 {
		t.Fatal("the kernel was asked for a collection")
	}
}

func TestExternalServiceModelsStillReadOneInstanceByKey(t *testing.T) {
	model := externalPerson(t)
	service, ctx := serviceFixture(t, &modelKernel{get: func(_ context.Context, r *contracts.GetInstanceByKeyRequest) (*contracts.GetInstanceByKeyResponse, error) {
		return &contracts.GetInstanceByKeyResponse{ReadModel: `{"name":"Ada"}`}, nil
	}}, model.Descriptor())
	result, err := readmodels.For(service, model).Get(ctx, "ada")
	if err != nil || !result.Exists || result.Value.Name != "Ada" {
		t.Fatalf("result %+v err %v", result, err)
	}
}
