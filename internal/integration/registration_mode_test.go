//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"context"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/readmodels"
)

type deployedPersonNamed struct{ Name string }
type deployedPerson struct{ Name string }

func deployedRegistry(t *testing.T) (*chronicle.Registry, readmodels.Model[deployedPerson]) {
	t.Helper()
	registry := chronicle.NewRegistry()
	event, err := chronicle.RegisterEvent[deployedPersonNamed](registry, events.WithID("deployed-person-named"))
	if err != nil {
		t.Fatal(err)
	}
	model, err := chronicle.RegisterReadModel[deployedPerson](registry, readmodels.WithIdentifier("deployed-person"))
	if err != nil {
		t.Fatal(err)
	}
	builder := projections.NewBuilder("deployed-person", model, projections.AutoMap())
	projections.From(builder, event, nil)
	projection, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.AddProjection(projection); err != nil {
		t.Fatal(err)
	}
	return registry, model
}

func TestKernelRestrictedRegistrationModesUseDeployedDefinitions(t *testing.T) {
	f := newKernelFixture(t)
	deployment, _ := deployedRegistry(t)
	if _, err := f.client(deployment).EventStore(f.ctx, f.storeName); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name      string
		mode      chronicle.RegistrationMode
		namespace chronicle.Namespace
	}{
		{"event types only", chronicle.RegistrationEventTypesOnly, chronicle.DefaultNamespace},
		{"at deployment", chronicle.RegistrationAtDeployment, chronicle.DefaultNamespace},
		{"at deployment in a namespace nobody ensured", chronicle.RegistrationAtDeployment, "undeployed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registry, model := deployedRegistry(t)
			client := f.client(registry, chronicle.WithRegistrationMode(tc.mode))
			store, err := client.EventStore(f.ctx, f.storeName, chronicle.WithNamespace(tc.namespace))
			if err != nil {
				t.Fatal(err)
			}
			source := events.SourceID(tc.name)
			appendSuccessfully(t, f.ctx, store, source, deployedPersonNamed{Name: tc.name})
			awaitDeployedPerson(t, f.ctx, readmodels.For(store.ReadModels(), model), readmodels.Key(source), tc.name)
		})
	}
}

func awaitDeployedPerson(t *testing.T, ctx context.Context, reader *readmodels.Reader[deployedPerson], key readmodels.Key, want string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		got, err := reader.Get(ctx, key)
		if err == nil && got.Exists && got.Value.Name == want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("the deployed projection did not handle the append: %+v, %v", got, err)
		case <-ticker.C:
		}
	}
}
