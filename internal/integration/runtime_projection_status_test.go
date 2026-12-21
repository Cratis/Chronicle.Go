//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"context"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	contracts "github.com/cratis/chronicle.go/contracts/projections"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

func TestKernelProjectionStatusIgnoresForeignFailedRevision(t *testing.T) {
	f := newKernelFixture(t)
	registry := chronicle.NewRegistry()
	_, err := chronicle.RegisterEvent[RuntimeItemCreated](registry)
	if err != nil {
		t.Fatal(err)
	}
	model, err := chronicle.RegisterReadModel[RuntimeOriginal](registry)
	if err != nil {
		t.Fatal(err)
	}
	first := f.client(registry)
	if _, err := first.EventStore(f.ctx, f.storeName); err != nil {
		t.Fatal(err)
	}
	if err := first.Ready(f.ctx); err != nil {
		t.Fatal(err)
	}
	poisonAnonymousProjectionStatus(t, f, string(model.Identifier()))

	second := f.client(registry)
	store, err := second.EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	if err := second.Ready(f.ctx); err != nil {
		t.Fatal(err)
	}
	source := uuid.NewString()
	appendSuccessfully(t, f.ctx, store, events.SourceID(source), RuntimeItemCreated{Name: "after-foreign-failure"})
	awaitProjection(t, f.ctx, readmodels.For(store.ReadModels(), model), readmodels.Key(source), func(got RuntimeOriginal) bool {
		return got.Name == "after-foreign-failure"
	})
}

func poisonAnonymousProjectionStatus(t *testing.T, f *kernelFixture, readModel string) {
	t.Helper()
	client := contracts.NewProjectionsClient(f.conn)
	store := string(f.storeName)
	// Start from a definition the kernel accepted, so the request is well formed
	// and only the unknown read model makes the asynchronous apply fail.
	existing, err := client.GetAllDefinitions(f.ctx, &contracts.GetAllDefinitionsRequest{EventStore: store})
	if err != nil {
		t.Fatal(err)
	}
	var refused *contracts.ProjectionDefinition
	for _, definition := range existing.GetItems() {
		if definition.GetReadModel() == readModel {
			refused = proto.Clone(definition).(*contracts.ProjectionDefinition)
		}
	}
	if refused == nil {
		t.Fatalf("projection for %s not registered: %v", readModel, existing)
	}
	refused.Identifier, refused.ReadModel = "refused-226", "missing-226"
	_, err = client.Register(f.ctx, &contracts.RegisterRequest{
		EventStore: store, Owner: contracts.ProjectionOwner_PROJECTION_OWNER_Client,
		Projections: []*contracts.ProjectionDefinition{refused},
	})
	if err != nil {
		t.Fatalf("expected accepted registration followed by an asynchronous refusal: %v", err)
	}
	ctx, cancel := context.WithTimeout(f.ctx, 45*time.Second)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		result, err := client.GetRegistrationStatus(ctx, &contracts.GetRegistrationStatusRequest{EventStore: store})
		if err != nil {
			t.Fatal(err)
		}
		if result.GetState() == contracts.RegistrationState_Failed {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("anonymous projection registration did not fail: state=%v, error=%v", result.GetState(), ctx.Err())
		case <-ticker.C:
		}
	}
}
