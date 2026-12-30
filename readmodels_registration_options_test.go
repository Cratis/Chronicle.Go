// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"testing"

	contracts "github.com/cratis/chronicle.go/contracts/readmodels"
	"github.com/cratis/chronicle.go/readmodels"
)

func TestReadModelRegistrationOverrides(t *testing.T) {
	registry := NewRegistry()
	_, err := RegisterReadModel[Person](registry,
		readmodels.WithIdentifier("persisted-model"), readmodels.WithContainerName("people-v2"), readmodels.WithDisplayName("People"), readmodels.WithGeneration(2),
		readmodels.WithSink(readmodels.Sink{Type: readmodels.SQL, ConfigurationID: "00112233-4455-6677-8899-aabbccddeeff"}), readmodels.WithObserver(readmodels.Reducer, "person-reducer"))
	if err != nil {
		t.Fatal(err)
	}
	requests := make(chan *contracts.RegisterManyRequest, 1)
	kernel := &supervisedKernel{readModels: &readModelKernel{register: func(_ context.Context, r *contracts.RegisterManyRequest) error { requests <- r; return nil }}}
	client, ctx := supervisionClient(t, kernel, WithRegistry(registry))
	if _, err = client.EventStore(ctx, "store"); err != nil {
		t.Fatal(err)
	}
	actual := (<-requests).ReadModels[0]
	if actual.Type.Identifier != "persisted-model" || actual.Type.Generation != 2 || actual.ContainerName != "people-v2" || actual.DisplayName != "People" || actual.ObserverType != contracts.ReadModelObserverType_Reducer || actual.ObserverIdentifier != "person-reducer" || actual.Sink.TypeId != "SQL" || actual.Sink.ConfigurationId.Lo != 0x6677445500112233 || actual.Sink.ConfigurationId.Hi != 0xffeeddccbbaa9988 {
		t.Fatalf("overrides: %+v", actual)
	}
}

func TestExternalServiceSinkIsRegisteredWithItsServiceOperationsAndReplay(t *testing.T) {
	for name, tc := range map[string]struct {
		options []readmodels.ModelOption
		remove  string
		replay  contracts.ExternalServiceReplay
	}{
		"derived":    {[]readmodels.ModelOption{readmodels.WithExternalServiceSink("Customers", "PutCustomer", "GetCustomer")}, "", contracts.ExternalServiceReplay_Derived},
		"allowed":    {[]readmodels.ModelOption{readmodels.WithExternalServiceSink("Customers", "PutCustomer", "GetCustomer", readmodels.AllowReplay())}, "", contracts.ExternalServiceReplay_Allowed},
		"disallowed": {[]readmodels.ModelOption{readmodels.WithExternalServiceSink("Customers", "PutCustomer", "GetCustomer", readmodels.WithRemoveOperation("DeleteCustomer"), readmodels.DisallowReplay())}, "DeleteCustomer", contracts.ExternalServiceReplay_Disallowed},
	} {
		t.Run(name, func(t *testing.T) {
			registry := NewRegistry()
			if _, err := RegisterReadModel[Person](registry, append(tc.options, readmodels.WithObserver(readmodels.Reducer, "person-reducer"))...); err != nil {
				t.Fatal(err)
			}
			requests := make(chan *contracts.RegisterManyRequest, 1)
			kernel := &supervisedKernel{readModels: &readModelKernel{register: func(_ context.Context, r *contracts.RegisterManyRequest) error { requests <- r; return nil }}}
			client, ctx := supervisionClient(t, kernel, WithRegistry(registry))
			if _, err := client.EventStore(ctx, "store"); err != nil {
				t.Fatal(err)
			}
			sink := (<-requests).ReadModels[0].Sink
			external := sink.GetExternalService()
			if sink.TypeId != "ExternalService" || external.GetService() != "Customers" || external.GetUpsert() != "PutCustomer" || external.GetRead() != "GetCustomer" || external.GetRemove() != tc.remove || external.GetReplay() != tc.replay {
				t.Fatalf("sink: %+v", sink)
			}
		})
	}
}

func TestOtherSinksCarryNoExternalServiceConfiguration(t *testing.T) {
	registry := NewRegistry()
	if _, err := RegisterReadModel[Person](registry); err != nil {
		t.Fatal(err)
	}
	requests := make(chan *contracts.RegisterManyRequest, 1)
	kernel := &supervisedKernel{readModels: &readModelKernel{register: func(_ context.Context, r *contracts.RegisterManyRequest) error { requests <- r; return nil }}}
	client, ctx := supervisionClient(t, kernel, WithRegistry(registry))
	if _, err := client.EventStore(ctx, "store"); err != nil {
		t.Fatal(err)
	}
	if sink := (<-requests).ReadModels[0].Sink; sink.TypeId != "MongoDB" || sink.ExternalService != nil {
		t.Fatalf("sink: %+v", sink)
	}
}

func TestFurtherExternalServicesAreRegisteredInOrder(t *testing.T) {
	registry := NewRegistry()
	options := []readmodels.ModelOption{
		readmodels.WithExternalServiceSink("Directory", "PutUser", "GetUser"),
		readmodels.ThenWriteToExternalService(readmodels.ExternalServiceTarget{Service: "Mailbox", Upsert: "PutMailbox", Read: "GetMailbox"}),
		readmodels.ThenWriteToExternalService(readmodels.ExternalServiceTarget{Service: "Groups", Upsert: "PutMembership", Read: "GetMembership", Remove: "DeleteMembership"}),
		readmodels.WithObserver(readmodels.Reducer, "person-reducer"),
	}
	if _, err := RegisterReadModel[Person](registry, options...); err != nil {
		t.Fatal(err)
	}
	requests := make(chan *contracts.RegisterManyRequest, 1)
	kernel := &supervisedKernel{readModels: &readModelKernel{register: func(_ context.Context, r *contracts.RegisterManyRequest) error { requests <- r; return nil }}}
	client, ctx := supervisionClient(t, kernel, WithRegistry(registry))
	if _, err := client.EventStore(ctx, "store"); err != nil {
		t.Fatal(err)
	}
	then := (<-requests).ReadModels[0].Sink.GetExternalService().GetThen()
	if len(then) != 2 || then[0].GetService() != "Mailbox" || then[1].GetService() != "Groups" || then[1].GetRemove() != "DeleteMembership" {
		t.Fatalf("then: %+v", then)
	}
}
