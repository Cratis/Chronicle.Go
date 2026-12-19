//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"github.com/cratis/chronicle.go/reactors"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/google/uuid"
)

type ProtectedPersonV1 struct {
	Owner  string `chronicle:"subject"`
	Name   string `chronicle:"pii"`
	Secret string `chronicle:"encrypted(scope=namespace)"`
}
type ProtectedPerson struct {
	Owner     string `chronicle:"subject"`
	FirstName string `chronicle:"pii"`
	LastName  string `chronicle:"pii"`
	Secret    string `chronicle:"encrypted(scope=namespace)"`
}
type ProtectedPersonModel struct {
	ID        string `json:"id" chronicle:"key"`
	Owner     string `chronicle:"subject;set(ProtectedPerson)"`
	FirstName string `chronicle:"pii;set(ProtectedPerson)"`
	LastName  string `chronicle:"pii;set(ProtectedPerson)"`
}

type HistoricalProtectedPersonReactor struct{ deliveries chan evolutionDelivery }

func (r *HistoricalProtectedPersonReactor) Observe(ctx context.Context, e ProtectedPersonV1, ec events.Context) error {
	// Secret travels in Status's place as a released/unreleased flag; values are never printed.
	released := int32(0)
	if e.Secret == "migrated-secret" || e.Secret == "current-secret" {
		released = 1
	}
	select {
	case r.deliveries <- evolutionDelivery{ec.SourceID, ec.EventType.Generation, e.Name, released}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Chronicle#4456 (fixed in 19.32.2) makes migrations transform plaintext and
// protect every generation for the original subject. Chronicle#4623 (fixed in
// 19.181.3) releases every generation in GenerationalContent, and erases it with
// the subject, so the SDK decodes protected alternate generations and runs
// historical protected observers instead of refusing them.
func TestKernelProtectedEventGenerationMigrationProfile(t *testing.T) {
	f := newKernelFixture(t)
	subject := uuid.NewString()
	appendHistoricalProtectedPerson(t, f, subject)
	registry, model := protectedPersonRegistry(t)
	client := f.client(registry, chronicle.WithEventTypeGenerationValidation(true))
	store, err := client.EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	catalog := store.EventTypes()
	readSource := func(source events.SourceID) events.Appended {
		return readProtectedPersonSource(t, f.ctx, store, source)
	}
	awaitProtectedPersonMigration(t, f.ctx, catalog, readSource, subject)
	appendSuccessfully(t, f.ctx, store, "new", ProtectedPerson{Owner: subject, FirstName: "Grace", LastName: "Hopper", Secret: "current-secret"})
	assertProtectedPersonCurrent(t, catalog, readSource("new"))
	reader := readmodels.For(store.ReadModels(), model)
	assertProtectedPersonReplay(t, f.ctx, reader, subject)
	assertProtectedPersonOtherGenerations(t, catalog, readSource, false)
	assertHistoricalProtectedPersonReactorReleased(t, f)
	if err := store.Compliance().ErasePII(f.ctx, subject); err != nil {
		t.Fatal(err)
	}
	assertErasedProtectedPeople(t, catalog, readSource)
	assertProtectedPersonOtherGenerations(t, catalog, readSource, true)
	assertErasedProtectedPersonReplay(t, f.ctx, reader)
}

func appendHistoricalProtectedPerson(t *testing.T, f *kernelFixture, subject string) {
	t.Helper()
	first := f.client(integrationRegistry[ProtectedPersonV1](t, events.WithID("protected-person")), chronicle.WithEventTypeGenerationValidation(true))
	firstStore, err := first.EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	appendSuccessfully(t, f.ctx, firstStore, "old", ProtectedPersonV1{Owner: subject, Name: "Ada Lovelace", Secret: "migrated-secret"})
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
}

func protectedPersonRegistry(t *testing.T) (*chronicle.Registry, readmodels.Model[ProtectedPersonModel]) {
	t.Helper()
	registry := chronicle.NewRegistry()
	current, err := chronicle.RegisterEvent[ProtectedPerson](registry, events.WithID("protected-person"), events.WithGeneration(2))
	if err != nil {
		t.Fatal(err)
	}
	old, err := chronicle.RegisterEventGeneration[ProtectedPersonV1](registry, current, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err = chronicle.RegisterEventMigration(registry, current, old, events.Migration[ProtectedPerson, ProtectedPersonV1]{
		Upcast: func(b *events.MigrationBuilder[ProtectedPerson, ProtectedPersonV1]) {
			b.Split("FirstName", "Name", " ", 0).Split("LastName", "Name", " ", 1)
		},
		Downcast: func(b *events.MigrationBuilder[ProtectedPersonV1, ProtectedPerson]) {
			b.Combine("Name", " ", "FirstName", "LastName")
		},
	}); err != nil {
		t.Fatal(err)
	}
	model, err := chronicle.RegisterReadModel[ProtectedPersonModel](registry)
	if err != nil {
		t.Fatal(err)
	}
	return registry, model
}

func assertHistoricalProtectedPersonReactorReleased(t *testing.T, f *kernelFixture) {
	t.Helper()
	// A separate client adds the historical reactor once both events exist.
	registry, _ := protectedPersonRegistry(t)
	deliveries := make(chan evolutionDelivery, 8)
	if err := chronicle.RegisterReactor[*HistoricalProtectedPersonReactor](registry, func() *HistoricalProtectedPersonReactor { return &HistoricalProtectedPersonReactor{deliveries} }, reactors.WithID("protected-person-v1")); err != nil {
		t.Fatal(err)
	}
	client := f.client(registry, chronicle.WithEventTypeGenerationValidation(true))
	ctx, cancel := context.WithTimeout(f.ctx, 30*time.Second)
	defer cancel()
	// Opening the store registers and starts the reactor.
	if _, err := client.EventStore(ctx, f.storeName); err != nil {
		t.Fatal(err)
	}
	seen := map[events.SourceID]bool{}
	for len(seen) < 2 {
		select {
		case delivered := <-deliveries:
			want := "Ada Lovelace"
			if delivered.Source == "new" {
				want = "Grace Hopper"
			}
			if delivered.Generation != 1 || delivered.Name != want || delivered.Status != 1 {
				t.Fatalf("historical protected reactor got an unreleased value for %s (generation %d)", delivered.Source, delivered.Generation)
			}
			seen[delivered.Source] = true
		case <-ctx.Done():
			t.Fatalf("historical protected reactor deliveries: %v", seen)
		}
	}
}

func readProtectedPersonSource(t *testing.T, ctx context.Context, store *chronicle.EventStore, source events.SourceID) events.Appended {
	t.Helper()
	history, err := store.EventLog().ReadSource(ctx, source, eventsequences.SourceFilter{})
	if err != nil || len(history) != 1 {
		t.Fatalf("read %s: %d %v", source, len(history), err)
	}
	return history[0]
}

func awaitProtectedPersonMigration(t *testing.T, parent context.Context, catalog *events.Catalog, readSource func(events.SourceID) events.Appended, subject string) {
	t.Helper()
	// Historical backfill is a kernel job; wait for the migrated generation.
	ctx, cancel := context.WithTimeout(parent, 20*time.Second)
	defer cancel()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		upcast, err := events.Decode[ProtectedPerson](catalog, readSource("old"))
		if err == nil && upcast == (ProtectedPerson{Owner: subject, FirstName: "Ada", LastName: "Lovelace", Secret: "migrated-secret"}) {
			break
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("protected historical upcast: %+v %v", upcast, err)
		}
	}
}

func assertProtectedPersonCurrent(t *testing.T, catalog *events.Catalog, appended events.Appended) {
	t.Helper()
	latest, err := events.Decode[ProtectedPerson](catalog, appended)
	if err != nil {
		t.Fatalf("protected current read: %+v %v", latest, err)
	}
	if latest.FirstName != "Grace" || latest.Secret != "current-secret" {
		t.Fatalf("protected current read: %+v %v", latest, err)
	}
}

func assertProtectedPersonReplay(t *testing.T, ctx context.Context, reader *readmodels.Reader[ProtectedPersonModel], subject string) {
	t.Helper()
	replayed, err := reader.GetAll(ctx, new(events.Count(2)))
	if err != nil || len(replayed.Instances) != 2 {
		t.Fatalf("protected migrated replay: %+v %v", replayed, err)
	}
	for _, instance := range replayed.Instances {
		nameReleased := instance.Value.FirstName == "Ada" || instance.Value.FirstName == "Grace"
		if instance.Value.Owner != subject || !nameReleased {
			t.Fatalf("protected migrated replay value: %+v", instance.Value)
		}
	}
}

func assertProtectedPersonOtherGenerations(t *testing.T, catalog *events.Catalog, readSource func(events.SourceID) events.Appended, erased bool) {
	t.Helper()
	for _, source := range []events.SourceID{"old", "new"} {
		appended := readSource(source)
		assertProtectedPersonAlternateContent(t, source, appended, erased)
		assertProtectedPersonV1Decoded(t, catalog, source, appended, erased)
	}
}

func assertProtectedPersonV1Decoded(t *testing.T, catalog *events.Catalog, source events.SourceID, appended events.Appended, erased bool) {
	t.Helper()
	decoded, err := events.Decode[ProtectedPersonV1](catalog, appended)
	if err != nil {
		t.Fatalf("protected alternate-generation decode for %s: %v", source, err)
	}
	name, secret := "Ada Lovelace", "migrated-secret"
	if source == "new" {
		name, secret = "Grace Hopper", "current-secret"
	}
	if erased {
		name = ""
	}
	if decoded.Name != name || decoded.Secret != secret {
		t.Fatalf("protected alternate-generation decode for %s is not released (erased=%t)", source, erased)
	}
}

func assertProtectedPersonAlternateContent(t *testing.T, source events.SourceID, appended events.Appended, erased bool) {
	t.Helper()
	if len(appended.GenerationalContent) == 0 {
		t.Fatalf("kernel witness has no alternate generational content for %s", source)
	}
	if source == "new" {
		if _, ok := appended.GenerationalContent[1]; !ok {
			t.Fatal("kernel witness is missing generation 1 alternate content for new")
		}
	}
	// The historical event may expose a different alternate generation. Inspect
	// every supplied representation, not an SDK-decoded or invented fallback.
	for generation, content := range appended.GenerationalContent {
		assertProtectedPersonGenerationReleased(t, source, generation, content, erased)
	}
}

// assertProtectedPersonGenerationReleased checks that the kernel releases each
// generation's protected fields as their plaintext, with personal data emptied
// once the subject is erased. Values are never printed.
func assertProtectedPersonGenerationReleased(t *testing.T, source events.SourceID, generation events.Generation, content json.RawMessage, erased bool) {
	t.Helper()
	first, last, secret := "Ada", "Lovelace", "migrated-secret"
	if source == "new" {
		first, last, secret = "Grace", "Hopper", "current-secret"
	}
	if erased {
		first, last = "", ""
	}
	var want map[string]string
	switch generation {
	case 1:
		name := first + " " + last
		if erased {
			name = ""
		}
		want = map[string]string{"Name": name, "Secret": secret}
	case 2:
		want = map[string]string{"FirstName": first, "LastName": last, "Secret": secret}
	default:
		t.Fatalf("kernel witness has unexpected alternate generation %d for %s", generation, source)
	}
	var document map[string]any
	if err := json.Unmarshal(content, &document); err != nil || document == nil {
		t.Fatalf("kernel witness has invalid alternate generation %d for %s", generation, source)
	}
	for field, value := range want {
		if released, ok := document[field].(string); !ok || released != value {
			t.Fatalf("kernel does not release %s in alternate generation %d for %s (erased=%t)", field, generation, source, erased)
		}
	}
}

func assertErasedProtectedPeople(t *testing.T, catalog *events.Catalog, readSource func(events.SourceID) events.Appended) {
	t.Helper()
	for _, source := range []events.SourceID{"old", "new"} {
		erased, err := events.Decode[ProtectedPerson](catalog, readSource(source))
		if err != nil {
			t.Fatalf("erasure of migrated %s: %+v %v", source, erased, err)
		}
		piiErased := erased.FirstName == "" && erased.LastName == ""
		secretReleased := erased.Secret == "migrated-secret" || erased.Secret == "current-secret"
		if !piiErased || !secretReleased {
			t.Fatalf("erasure of migrated %s: %+v %v", source, erased, err)
		}
	}
}

func assertErasedProtectedPersonReplay(t *testing.T, ctx context.Context, reader *readmodels.Reader[ProtectedPersonModel]) {
	t.Helper()
	replayed, err := reader.GetAll(ctx, new(events.Count(2)))
	if err != nil || len(replayed.Instances) != 2 {
		t.Fatalf("erased migrated replay: %+v %v", replayed, err)
	}
	if replayed.Instances[0].Value.FirstName != "" || replayed.Instances[1].Value.FirstName != "" {
		t.Fatalf("erased migrated replay: %+v %v", replayed, err)
	}
}
