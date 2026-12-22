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
	"github.com/cratis/chronicle.go/jobs"
	"github.com/cratis/chronicle.go/observation"
	"github.com/cratis/chronicle.go/reactors"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/cratis/chronicle.go/reducers"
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

type HistoricalProtectedPersonState struct {
	Seen bool `json:"seen"`
}

type historicalProtectedPersonReactor struct {
	deliveries chan<- protectedPersonDelivery
}

func (r historicalProtectedPersonReactor) Observe(ctx context.Context, person ProtectedPersonV1, ec events.Context) error {
	return recordProtectedPersonDelivery(ctx, r.deliveries, person, ec)
}

type protectedPersonDelivery struct {
	source events.SourceID
	valid  bool
	erased bool
}

// Chronicle#4456 (19.32.2) makes migrations transform plaintext and protect
// each generation for the original subject. Chronicle#4623 (19.181.3) releases
// every registered generation. Check the raw kernel representation separately
// from typed reads and historical delivery before and after erasure.
func TestKernelProtectedEventGenerationMigrationProfile(t *testing.T) {
	t.Run("compatibility", func(t *testing.T) { protectedEventGenerationMigrationProfile(t, events.Compatibility) })
	t.Run("pinned", func(t *testing.T) { protectedEventGenerationMigrationProfile(t, events.Pinned) })
}

func protectedEventGenerationMigrationProfile(t *testing.T, delivery events.GenerationDelivery) {
	f := newKernelFixture(t)
	subject := uuid.NewString()
	appendHistoricalProtectedPerson(t, f, subject)
	registry, model := protectedPersonRegistry(t)
	reactorEvents, reducerEvents := registerHistoricalProtectedPersonObservers(t, registry, delivery)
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
	assertProtectedPersonDeliveries(t, f.ctx, reactorEvents, false)
	assertProtectedPersonDeliveries(t, f.ctx, reducerEvents, false)
	if err := store.Compliance().ErasePII(f.ctx, subject); err != nil {
		t.Fatal(err)
	}
	assertErasedProtectedPeople(t, catalog, readSource)
	assertProtectedPersonOtherGenerations(t, catalog, readSource, true)
	assertErasedProtectedPersonReplay(t, f.ctx, reader)
	for _, observer := range []struct {
		id         string
		deliveries <-chan protectedPersonDelivery
	}{{"protected-person-v1-reactor", reactorEvents}, {"protected-person-v1-reducer", reducerEvents}} {
		handle, err := store.Observers().Replay(f.ctx, observation.ID(observer.id), events.EventLog)
		if err != nil {
			t.Fatal("could not start historical replay")
		}
		assertProtectedPersonDeliveries(t, f.ctx, observer.deliveries, true)
		// The kernel removes a successful job, so absence is expected here. The
		// deliveries above are the evidence that the replay ran.
		job, err := store.Jobs().WaitForTerminalOrAbsent(f.ctx, handle.ID(), 20*time.Second)
		if err != nil {
			t.Fatalf("historical replay of %s did not finish: %v", observer.id, err)
		}
		if job != nil && job.Status() != jobs.CompletedSuccessfully {
			t.Fatalf("historical replay of %s ended with status %d", observer.id, job.Status())
		}
	}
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

func registerHistoricalProtectedPersonObservers(t *testing.T, registry *chronicle.Registry, delivery events.GenerationDelivery) (<-chan protectedPersonDelivery, <-chan protectedPersonDelivery) {
	t.Helper()
	reactorEvents, reducerEvents := make(chan protectedPersonDelivery, 8), make(chan protectedPersonDelivery, 8)
	if err := chronicle.RegisterReactor[historicalProtectedPersonReactor](registry, func() historicalProtectedPersonReactor {
		return historicalProtectedPersonReactor{deliveries: reactorEvents}
	}, reactors.WithID("protected-person-v1-reactor"), reactors.WithGenerationDelivery(delivery)); err != nil {
		t.Fatal("could not register historical protected reactor")
	}
	model, err := chronicle.RegisterReadModel[HistoricalProtectedPersonState](registry)
	if err != nil {
		t.Fatal("could not register historical reducer model")
	}
	if err := chronicle.RegisterReducerHandlers(registry, model, "protected-person-v1-reducer", []reducers.Handler{
		reducers.On(func(ctx context.Context, person ProtectedPersonV1, _ *HistoricalProtectedPersonState, ec events.Context) (*HistoricalProtectedPersonState, error) {
			return &HistoricalProtectedPersonState{Seen: true}, recordProtectedPersonDelivery(ctx, reducerEvents, person, ec)
		}),
	}, reducers.WithGenerationDelivery(delivery)); err != nil {
		t.Fatal("could not register historical protected reducer")
	}
	return reactorEvents, reducerEvents
}

func recordProtectedPersonDelivery(ctx context.Context, output chan<- protectedPersonDelivery, person ProtectedPersonV1, ec events.Context) error {
	erased := person.Name == ""
	valid := ec.EventType.Generation == 1 && releasedProtectedPersonV1(ec.SourceID, person, erased)
	select {
	case output <- protectedPersonDelivery{source: ec.SourceID, valid: valid, erased: erased}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func assertProtectedPersonDeliveries(t *testing.T, ctx context.Context, input <-chan protectedPersonDelivery, erased bool) {
	t.Helper()
	seen := make(map[events.SourceID]bool)
	for !seen["old"] || !seen["new"] {
		select {
		case delivery := <-input:
			if !delivery.valid || delivery.erased != erased {
				t.Fatal("historical observer: unexpected Name, Secret or generation")
			}
			seen[delivery.source] = true
		case <-ctx.Done():
			t.Fatal("historical observer did not receive both event sources")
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
			t.Fatal("protected historical upcast did not release Owner, FirstName, LastName and Secret")
		}
	}
}

func assertProtectedPersonCurrent(t *testing.T, catalog *events.Catalog, appended events.Appended) {
	t.Helper()
	latest, err := events.Decode[ProtectedPerson](catalog, appended)
	if err != nil {
		t.Fatal("protected current read: unexpected FirstName or Secret")
	}
	if latest.FirstName != "Grace" || latest.Secret != "current-secret" {
		t.Fatal("protected current read: unexpected FirstName or Secret")
	}
}

func assertProtectedPersonReplay(t *testing.T, ctx context.Context, reader *readmodels.Reader[ProtectedPersonModel], subject string) {
	t.Helper()
	replayed, err := reader.GetAll(ctx, new(events.Count(2)))
	if err != nil || len(replayed.Instances) != 2 {
		t.Fatal("expected two protected migrated replay instances")
	}
	for _, instance := range replayed.Instances {
		nameReleased := instance.Value.FirstName == "Ada" || instance.Value.FirstName == "Grace"
		if instance.Value.Owner != subject || !nameReleased {
			t.Fatal("protected migrated replay: unexpected Owner or FirstName")
		}
	}
}

func assertProtectedPersonOtherGenerations(t *testing.T, catalog *events.Catalog, readSource func(events.SourceID) events.Appended, erased bool) {
	t.Helper()
	for _, source := range []events.SourceID{"old", "new"} {
		appended := readSource(source)
		assertProtectedPersonAlternateContent(t, source, appended, erased)
		if person, err := events.Decode[ProtectedPersonV1](catalog, appended); err != nil || !releasedProtectedPersonV1(source, person, erased) {
			t.Fatal("protected alternate-generation decode: unexpected Name or Secret")
		}
	}
}

func releasedProtectedPersonV1(source events.SourceID, person ProtectedPersonV1, erased bool) bool {
	name, secret := "Ada Lovelace", "migrated-secret"
	if source == "new" {
		name, secret = "Grace Hopper", "current-secret"
	}
	if erased {
		name = ""
	}
	return person.Name == name && person.Secret == secret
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
			t.Fatal("erasure of migrated event: unexpected FirstName, LastName or Secret")
		}
		piiErased := erased.FirstName == "" && erased.LastName == ""
		secretReleased := erased.Secret == "migrated-secret" || erased.Secret == "current-secret"
		if !piiErased || !secretReleased {
			t.Fatal("erasure of migrated event: unexpected FirstName, LastName or Secret")
		}
	}
}

func assertErasedProtectedPersonReplay(t *testing.T, ctx context.Context, reader *readmodels.Reader[ProtectedPersonModel]) {
	t.Helper()
	replayed, err := reader.GetAll(ctx, new(events.Count(2)))
	if err != nil || len(replayed.Instances) != 2 {
		t.Fatal("erased migrated replay: unexpected FirstName or instance count")
	}
	if replayed.Instances[0].Value.FirstName != "" || replayed.Instances[1].Value.FirstName != "" {
		t.Fatal("erased migrated replay: unexpected FirstName or instance count")
	}
}
