// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen_test

import (
	"reflect"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/tools/testdata/registrations"
)

type eventIdentity struct {
	ref        events.TypeRef
	historical bool
}

func TestGeneratedEventCatalogMatchesManualRegistration(t *testing.T) {
	generated, manual := chronicle.NewRegistry(), chronicle.NewRegistry()
	if _, err := registrations.RegisterChronicleArtifacts(generated); err != nil {
		t.Fatal(err)
	}
	registerManually(t, manual)

	got, want := eventCatalog(t, generated), eventCatalog(t, manual)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("generated catalog = %v, manual catalog = %v", got, want)
	}
	orderType := reflect.TypeFor[registrations.OrderPlaced]()
	if expected := (eventIdentity{ref: events.TypeRef{ID: "OrderPlaced", Generation: 1}}); got[orderType] != expected {
		t.Errorf("default event = %+v, want %+v", got[orderType], expected)
	}
	legacyType := reflect.TypeFor[registrations.LegacySubscription]()
	if expected := (eventIdentity{ref: events.TypeRef{ID: "SubscriptionChanged", Generation: 1}, historical: true}); got[legacyType] != expected {
		t.Errorf("historical event = %+v, want %+v", got[legacyType], expected)
	}
}

func registerManually(t *testing.T, registry *chronicle.Registry) {
	t.Helper()
	if _, err := chronicle.RegisterEvent[registrations.OrderPlaced](registry); err != nil {
		t.Fatal(err)
	}
	if _, err := chronicle.RegisterEvent[registrations.InvoicePaid](registry, events.WithID("payments.paid")); err != nil {
		t.Fatal(err)
	}
	if _, err := chronicle.RegisterEvent[registrations.OrderConfirmed](registry); err != nil {
		t.Fatal(err)
	}
	current, err := chronicle.RegisterEvent[registrations.SubscriptionChanged](registry, events.WithGeneration(2))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := chronicle.RegisterEventGeneration[registrations.LegacySubscription](registry, current, 1, events.WithID("SubscriptionChanged")); err != nil {
		t.Fatal(err)
	}
}

func eventCatalog(t *testing.T, registry *chronicle.Registry) map[reflect.Type]eventIdentity {
	t.Helper()
	artifacts := registryArtifacts(t, registry)
	catalog := make(map[reflect.Type]eventIdentity)
	for _, d := range artifacts.Events.Descriptors() {
		catalog[d.GoType()] = eventIdentity{d.Ref(), d.IsHistorical()}
	}
	return catalog
}

func registryArtifacts(t *testing.T, registry *chronicle.Registry, options ...chronicle.ClientOption) chronicle.Artifacts {
	t.Helper()
	client, err := chronicle.NewClient(append([]chronicle.ClientOption{chronicle.WithRegistry(registry)}, options...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	artifacts, err := client.Artifacts("registration-test")
	if err != nil {
		t.Fatal(err)
	}
	return artifacts
}
