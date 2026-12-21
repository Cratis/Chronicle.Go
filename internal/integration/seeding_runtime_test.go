//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"context"
	"slices"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/contracts/namespaces"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"github.com/cratis/chronicle.go/internal/wire"
	"github.com/cratis/chronicle.go/reactors"
	"github.com/cratis/chronicle.go/seeding"
	"github.com/google/uuid"
)

func TestKernelRuntimeSeedBatchReachesExistingAndFutureNamespacesAdditively(t *testing.T) {
	fixture := newKernelFixture(t)
	registry := integrationRegistry[CatalogSeeded](t, events.WithID("go-catalog-seeded"), events.WithTags("reference-data"))
	if err := chronicle.RegisterSeederFunc(registry, func(b *seeding.Builder) error {
		seeding.For(b, "startup", CatalogSeeded{Name: "Startup"})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	client := fixture.client(registry)
	store, err := client.EventStore(fixture.ctx, fixture.storeName)
	if err != nil {
		t.Fatal(err)
	}
	if err = client.Ready(fixture.ctx); err != nil {
		t.Fatal(err)
	}
	// The kernel creates the event store on first connect; a namespace can only be
	// ensured once the store exists.
	ensureRuntimeSeedNamespace(t, fixture, "rtnow")
	observed := make(chan string, 64)
	declaration, err := reactors.DefineHandler(reactors.ID("runtime-seed-"+uuid.NewString()), func(ctx context.Context, event CatalogSeeded) error {
		select {
		case observed <- event.Name:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if result, registerErr := store.RegisterReactor(fixture.ctx, declaration); registerErr != nil || !result.Published || !result.Outcome.IsSuccess() {
		t.Fatalf("runtime reactor not acknowledged: %+v %v", result, registerErr)
	}
	now, err := client.EventStore(fixture.ctx, fixture.storeName, chronicle.WithNamespace("rtnow"))
	if err != nil {
		t.Fatal(err)
	}

	registerRuntimeSeeds(t, fixture, store, "Runtime", true)
	awaitRuntimeSeed(t, fixture, observed, "Runtime")
	first := assertRuntimeSeeds(t, fixture, store, now, []string{"Runtime"})

	// An identical batch appends nothing.
	registerRuntimeSeeds(t, fixture, store, "Runtime", true)
	if again := assertRuntimeSeeds(t, fixture, store, now, []string{"Runtime"}); !slices.Equal(again, first) {
		t.Fatalf("identical batch moved seeds: %v, want %v", again, first)
	}

	// Changed content is a new identity: a new event is appended and the old one stays.
	registerRuntimeSeeds(t, fixture, store, "Runtime v2", false)
	if changed := assertRuntimeSeeds(t, fixture, store, now, []string{"Runtime", "Runtime v2"}); changed[0] != first[0] {
		t.Fatalf("changed batch moved the first seed: %v, want %v", changed[0], first[0])
	}

	ensureRuntimeSeedNamespace(t, fixture, "rtlater")
	later, err := client.EventStore(fixture.ctx, fixture.storeName, chronicle.WithNamespace("rtlater"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = later.WaitForRegistration(fixture.ctx); err != nil {
		t.Fatal(err)
	}
	awaitRuntimeGlobalSeeds(t, fixture, later, 2)
	assertSeedSource(t, fixture, later, "startup", []string{"Startup"})
	assertSeedSource(t, fixture, later, "rt-global", []string{"Runtime", "Runtime v2"})
	assertSeedSource(t, fixture, later, "rt-local", nil)
}

func registerRuntimeSeeds(t *testing.T, fixture *kernelFixture, store *chronicle.EventStore, global string, withLocal bool) {
	t.Helper()
	batch, err := store.PrepareSeeds(seeding.Func(func(b *seeding.Builder) error {
		seeding.For(b, "rt-global", CatalogSeeded{Name: global})
		if withLocal {
			seeding.For(b.ForNamespace("rtnow"), "rt-local", CatalogSeeded{Name: "Local"})
		}
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	if err = batch.Register(fixture.ctx); err != nil {
		t.Fatal(err)
	}
}

// assertRuntimeSeeds checks the default and rtnow namespaces and returns the global
// seed positions. The namespaced entry exists only in rtnow, from the first batch on.
func assertRuntimeSeeds(t *testing.T, fixture *kernelFixture, store, now *chronicle.EventStore, global []string) []events.SequenceNumber {
	t.Helper()
	var positions []events.SequenceNumber
	for _, handle := range []*chronicle.EventStore{store, now} {
		assertSeedSource(t, fixture, handle, "startup", []string{"Startup"})
		positions = assertSeedSource(t, fixture, handle, "rt-global", global)
	}
	assertSeedSource(t, fixture, now, "rt-local", []string{"Local"})
	assertSeedSource(t, fixture, store, "rt-local", nil)
	return positions
}

func awaitRuntimeSeed(t *testing.T, fixture *kernelFixture, observed <-chan string, name string) {
	t.Helper()
	deadline := time.After(60 * time.Second)
	for {
		select {
		case got := <-observed:
			if got == name {
				return
			}
		case <-deadline:
			t.Fatal("runtime reactor never observed seed", name)
		case <-fixture.ctx.Done():
			t.Fatal(fixture.ctx.Err())
		}
	}
}

// awaitRuntimeGlobalSeeds polls because the kernel gives a namespace created
// later its global seeds asynchronously and exposes no completion signal.
func awaitRuntimeGlobalSeeds(t *testing.T, fixture *kernelFixture, store *chronicle.EventStore, want int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(fixture.ctx, 30*time.Second)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		got, err := store.EventLog().ReadSource(ctx, "rt-global", eventsequences.SourceFilter{})
		if err != nil {
			t.Fatalf("later namespace seed read: %v", err)
		}
		if len(got) >= want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("later namespace has %d of %d global seeds after bounded wait: %v", len(got), want, ctx.Err())
		case <-ticker.C:
		}
	}
}

func ensureRuntimeSeedNamespace(t *testing.T, fixture *kernelFixture, namespace string) {
	t.Helper()
	response, err := namespaces.NewNamespacesClient(fixture.conn).EnsureNamespace(fixture.ctx, &namespaces.EnsureNamespaceRequest{EventStore: string(fixture.storeName), Namespace: namespace})
	if err != nil {
		t.Fatal(err)
	}
	if err := wire.CheckEnvelope(response); err != nil {
		t.Fatal(err)
	}
}
