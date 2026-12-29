// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package readmodels_test

import (
	"testing"

	"github.com/cratis/chronicle.go/readmodels"
)

func TestFurtherExternalServicesAreKeptInOrder(t *testing.T) {
	d := externalPerson(t,
		readmodels.WithObserver(readmodels.Reducer, "r"),
		readmodels.ThenWriteToExternalService(readmodels.ExternalServiceTarget{Service: "Mailbox", Upsert: "PutMailbox", Read: "GetMailbox"}),
		readmodels.ThenWriteToExternalService(readmodels.ExternalServiceTarget{Service: "Groups", Upsert: "PutMembership", Read: "GetMembership", Remove: "DeleteMembership"})).Descriptor()
	targets := d.ExternalServiceTargets()
	if len(targets) != 2 || targets[0].Service != "Mailbox" || targets[1].Remove != "DeleteMembership" {
		t.Fatalf("targets: %+v", targets)
	}
	targets[0].Service = "changed"
	if d.ExternalServiceTargets()[0].Service != "Mailbox" {
		t.Fatal("the targets are not a copy")
	}
	if got := externalPerson(t).Descriptor().ExternalServiceTargets(); got != nil {
		t.Fatalf("a model without further services reports %v", got)
	}
}

func TestFurtherExternalServicesThatAreIncompleteOrRepeatedAreRefused(t *testing.T) {
	for name, target := range map[string]readmodels.ExternalServiceTarget{
		"service":  {Upsert: "Put", Read: "Get"},
		"upsert":   {Service: "Mailbox", Read: "Get"},
		"read":     {Service: "Mailbox", Upsert: "Put"},
		"repeated": {Service: "Customers", Upsert: "Put", Read: "Get"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := readmodels.Define[Person](readmodels.WithExternalServiceSink("Customers", "PutCustomer", "GetCustomer"), readmodels.ThenWriteToExternalService(target))
			if err == nil {
				t.Fatal("expected the declaration to be refused")
			}
		})
	}
}

func TestFurtherExternalServicesNeedAnExternalServiceSink(t *testing.T) {
	if _, err := readmodels.Define[Person](readmodels.ThenWriteToExternalService(readmodels.ExternalServiceTarget{Service: "Mailbox", Upsert: "Put", Read: "Get"})); err == nil {
		t.Fatal("expected a model stored in Chronicle to refuse further external services")
	}
}
