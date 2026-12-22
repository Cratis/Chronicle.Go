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
	"github.com/cratis/chronicle.go/reactors"
	"github.com/google/uuid"
)

type RuntimeReactorEvent struct {
	Name string `json:"name"`
}

func TestKernelRuntimeReactorAdditionReceivesEventsAcrossReconnect(t *testing.T) {
	f := newKernelFixture(t)
	uri, err := chronicle.ParseConnectionString(f.endpoint)
	if err != nil {
		t.Fatal(err)
	}
	relay := newRelay(t, uri.Addresses()[0].String())
	registry := chronicle.NewRegistry()
	if _, err = chronicle.RegisterEvent[RuntimeReactorEvent](registry); err != nil {
		t.Fatal(err)
	}
	client := f.client(registry, chronicle.WithConnectionString("chronicle://"+relay.listener.Addr().String()))
	store, err := client.EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	if err = client.Ready(f.ctx); err != nil {
		t.Fatal(err)
	}
	observed := make(chan string, 16)
	declaration, err := reactors.DefineHandler(reactors.ID("runtime-added-"+uuid.NewString()), func(_ context.Context, event RuntimeReactorEvent) error {
		observed <- event.Name
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	result, err := store.RegisterReactor(f.ctx, declaration)
	if err != nil || !result.Published || !result.Outcome.IsSuccess() {
		t.Fatalf("runtime reactor not acknowledged: %+v %v", result, err)
	}
	await := func(name string) {
		t.Helper()
		deadline := time.After(60 * time.Second)
		for {
			select {
			case got := <-observed:
				if got == name {
					return
				}
			case <-deadline:
				t.Fatal("reactor never observed", name)
			case <-f.ctx.Done():
				t.Fatal(f.ctx.Err())
			}
		}
	}
	appendSuccessfully(t, f.ctx, store, events.SourceID(uuid.NewString()), RuntimeReactorEvent{Name: "after-add"})
	await("after-add")
	relay.cut()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		outcome, waitErr := store.WaitForRegistration(f.ctx)
		if waitErr == nil && outcome.IsSuccess() && outcome.Generation > result.Outcome.Generation {
			break
		}
		select {
		case <-f.ctx.Done():
			t.Fatal(f.ctx.Err())
		case <-ticker.C:
		}
	}
	appendSuccessfully(t, f.ctx, store, events.SourceID(uuid.NewString()), RuntimeReactorEvent{Name: "after-reconnect"})
	await("after-reconnect")
}
