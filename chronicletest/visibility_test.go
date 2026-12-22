// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicletest_test

import (
	"errors"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/chronicletest"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
)

type AccountAnnounced struct{ Name string }

func TestSubstituteKeepsPublicEventsOutOfEventLog(t *testing.T) {
	registry := eventRegistry(t)
	if _, err := chronicle.RegisterEvent[AccountAnnounced](registry, events.WithPublic()); err != nil {
		t.Fatal(err)
	}
	s := chronicletest.NewEventScenario(t, chronicletest.Config{Registry: registry})
	ctx := t.Context()
	value := AccountAnnounced{Name: "Ada"}
	want := eventsequences.PublicEventTypeCannotBeAppendedToEventLog
	result, err := s.EventLog().Append(ctx, "account", value)
	if err != nil || result.Disposition != eventsequences.Rejected || !errors.Is(result.Err(), want) {
		t.Fatalf("log append: %+v, %v", result, err)
	}
	batch, err := s.EventLog().AppendMany(ctx, "account", []any{AccountOpened{Name: "Ada"}, value})
	if err != nil || batch.Disposition != eventsequences.Rejected || !errors.Is(batch.Err(), want) {
		t.Fatalf("log batch: %+v, %v", batch, err)
	}
	if err := s.Given(ctx, "account", value); !errors.Is(err, want) {
		t.Fatalf("seed error = %v, want %v", err, want)
	}
	history, err := s.EventLog().ReadSource(ctx, "account", eventsequences.SourceFilter{})
	if err != nil || len(history) != 0 {
		t.Fatalf("rejected writes left %d log events: %v", len(history), err)
	}
	outbox, err := s.Store.EventSequence(events.Outbox)
	if err != nil {
		t.Fatal(err)
	}
	result, err = outbox.Append(ctx, "account", value)
	if err != nil || result.Disposition != eventsequences.Committed || result.Err() != nil {
		t.Fatalf("outbox append: %+v, %v", result, err)
	}
}
