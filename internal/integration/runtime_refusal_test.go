//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"errors"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/cratis/chronicle.go/reducers"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestKernelRuntimeReducerRefusedAdditionLeavesAppendsWorking(t *testing.T) {
	f := newKernelFixture(t)
	seed := f.client(integrationRegistry[RuntimeItemCreated](t))
	seedStore, err := seed.EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := seedStore.RegisterReducer(f.ctx, kernelContainerWitness(t, "count-a")); err != nil || !result.Published {
		t.Fatal(result, err)
	}
	client := f.client(integrationRegistry[RuntimeItemCreated](t))
	store, err := client.EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	result, err := store.RegisterReducer(f.ctx, kernelContainerWitness(t, "count-b"))
	var refusal *chronicle.RegistrationError
	if result.Published || !errors.As(err, &refusal) || status.Code(err) != codes.FailedPrecondition {
		t.Fatal(result, err)
	}
	if _, found := store.ReadModels().Catalog().LookupIdentifier("container-witness"); found {
		t.Fatal("refused model retained")
	}
	appendSuccessfully(t, f.ctx, store, events.SourceID(uuid.NewString()), RuntimeItemCreated{Name: "after-refusal"})
	addKernelRuntimeReducer(t, f.ctx, store)
}

func kernelContainerWitness(t *testing.T, container string) reducers.Declaration {
	t.Helper()
	model, err := readmodels.Define[RuntimeReducedCount](readmodels.WithIdentifier("container-witness"), readmodels.WithContainerName(container))
	if err != nil {
		t.Fatal(err)
	}
	declaration, err := reducers.DefineHandlers(model, "container-witness", []reducers.Handler{reducers.On(countRuntimeItem)})
	if err != nil {
		t.Fatal(err)
	}
	return declaration
}
