// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package eventsequences_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/cratis/chronicle.go/contracts/sequences"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/internal/kernelcapability"
)

var appendWithSchedulesKernel = &kernelcapability.Capabilities{ScheduledAppends: true, AppendWithSchedules: true}

func tail(context.Context, any) (any, error) { return tailResponse(6), nil }

func manyOK(schedules ...*sequences.ScheduleAppendResult) rpcHandler {
	return func(context.Context, any) (any, error) {
		return &sequences.CommandResult_AppendManyResponse{IsAuthorized: true, Response: &sequences.AppendManyResponse{
			IsSuccess: true, SequenceNumbers: []uint64{7}, Schedules: schedules, ConcurrencyCheckPerformed: true,
		}}, nil
	}
}

func grantedAndExpiry(key string) ([]eventsequences.Entry, []eventsequences.ScheduledEntry) {
	due := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	return []eventsequences.Entry{{Source: "vessel-1", Event: opened{"granted"}}},
		[]eventsequences.ScheduledEntry{{Key: key, Due: due, Entry: eventsequences.Entry{Source: "vessel-1", Event: opened{"expired"}}}}
}

func TestAppendBatchWithSchedulesSendsTheEventsAndTheSchedulesInOneRequest(t *testing.T) {
	var got *sequences.AppendManyForEventSourcesRequest
	var appends int
	sequence, _ := scheduleFixture(t, appendWithSchedulesKernel, map[string]rpcHandler{"TailSequenceNumber": tail, "AppendManyForEventSources": func(ctx context.Context, request any) (any, error) {
		appends++
		got = request.(*sequences.AppendManyForEventSourcesRequest)
		return manyOK(&sequences.ScheduleAppendResult{Status: sequences.ScheduleAppendStatus_Scheduled, Revision: 1})(ctx, request)
	}})
	entries, schedules := grantedAndExpiry("trial:vessel-1")

	result, err := sequence.AppendBatchWithSchedules(testContext(t), entries, schedules)
	if err != nil || result.Disposition != eventsequences.Committed {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if appends != 1 || len(got.Events) != 1 || len(got.Schedules) != 1 {
		t.Fatalf("appends=%d request=%v", appends, got)
	}
	scheduled := got.Schedules[0]
	if scheduled.Key != "trial:vessel-1" || scheduled.Due.Value != "2026-12-15T10:00:00.0000000+00:00" || scheduled.Event.EventSourceId != "vessel-1" {
		t.Fatalf("schedule=%v", scheduled)
	}
	if scheduled.Event.EventType.Id != "opened" || scheduled.Event.Content != `{"value":"expired"}` {
		t.Fatalf("event=%v content=%s", scheduled.Event.EventType, scheduled.Event.Content)
	}
	if len(scheduled.Event.Tags) != 1 || scheduled.Event.Tags[0] != "static" {
		t.Fatalf("tags=%v", scheduled.Event.Tags)
	}
	if len(result.Schedules) != 1 || result.Schedules[0].Status != eventsequences.Scheduled || result.Schedules[0].Revision != 1 || !result.Schedules[0].IsScheduled() {
		t.Fatalf("schedules=%+v", result.Schedules)
	}
}

func TestTaggedPreparedBatchSendsSchedulesInTheSameRequest(t *testing.T) {
	var got *sequences.AppendManyForEventSourcesWithNamedTagsRequest
	var appends int
	sequence, _ := scheduleFixture(t, appendWithSchedulesKernel, map[string]rpcHandler{
		"TailSequenceNumber": tail,
		"AppendManyForEventSourcesWithNamedTags": func(ctx context.Context, request any) (any, error) {
			appends++
			got = request.(*sequences.AppendManyForEventSourcesWithNamedTagsRequest)
			return manyOK(&sequences.ScheduleAppendResult{Status: sequences.ScheduleAppendStatus_Scheduled, Revision: 1})(ctx, request)
		},
	})
	entries, schedules := grantedAndExpiry("trial:vessel-1")
	entries[0].NamedTags = []events.NamedTag{{Name: "region", Value: "north"}}
	ctx := testContext(t)
	batch, err := sequence.PrepareBatch(ctx, entries)
	if err != nil {
		t.Fatal(err)
	}
	batch, err = batch.WithSchedules(ctx, schedules)
	if err != nil {
		t.Fatal(err)
	}
	result, err := sequence.AppendPreparedBatch(ctx, batch)
	if err != nil || result.Disposition != eventsequences.Committed {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if appends != 1 || len(got.GetEvents()) != 1 || len(got.GetSchedules()) != 1 {
		t.Fatalf("appends=%d request=%v", appends, got)
	}
	tag := got.Events[0].GetNamedTags()
	schedule := got.Schedules[0]
	if len(tag) != 1 || tag[0].GetName() != "region" || tag[0].GetValue() != "north" || schedule.GetKey() != "trial:vessel-1" || schedule.GetEvent().GetContent() != `{"value":"expired"}` {
		t.Fatalf("tags=%v schedule=%v", tag, schedule)
	}
}

func TestAppendBatchWithSchedulesIsRejectedWhenAScheduleIsRefused(t *testing.T) {
	sequence, _ := scheduleFixture(t, appendWithSchedulesKernel, map[string]rpcHandler{"TailSequenceNumber": tail, "AppendManyForEventSources": func(context.Context, any) (any, error) {
		return &sequences.CommandResult_AppendManyResponse{IsAuthorized: true, Response: &sequences.AppendManyResponse{
			Errors: []string{"SchedulesRefused", "Scheduled append 'trial:vessel-1': invalid"}, HasErrors: true,
		}}, nil
	}})
	entries, schedules := grantedAndExpiry("trial:vessel-1")

	result, err := sequence.AppendBatchWithSchedules(testContext(t), entries, schedules)
	if err != nil || result.Disposition != eventsequences.Rejected || len(result.Positions) != 0 || len(result.Schedules) != 0 {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if len(result.Errors) != 2 || result.Errors[0] != eventsequences.SchedulesRefused {
		t.Fatalf("errors=%v", result.Errors)
	}
}

func TestAppendBatchWithSchedulesTellsAKeyBeingDeliveredFromAnUnknownOutcome(t *testing.T) {
	sequence, _ := scheduleFixture(t, appendWithSchedulesKernel, map[string]rpcHandler{"TailSequenceNumber": tail, "AppendManyForEventSources": func(context.Context, any) (any, error) {
		return &sequences.CommandResult_AppendManyResponse{IsAuthorized: true, Response: &sequences.AppendManyResponse{
			Errors: []string{"SchedulesDelivering"}, HasErrors: true,
		}}, nil
	}})
	entries, schedules := grantedAndExpiry("trial:vessel-1")

	result, err := sequence.AppendBatchWithSchedules(testContext(t), entries, schedules)
	if err != nil || result.Disposition != eventsequences.Rejected || result.Errors[0] != eventsequences.SchedulesDelivering {
		t.Fatalf("result=%+v err=%v", result, err)
	}
}

func TestAppendBatchWithSchedulesRefusesAKernelThatCannotCommitThemTogetherAndSendsNothing(t *testing.T) {
	for name, kernel := range map[string]*kernelcapability.Capabilities{
		"scheduled appends only": {ScheduledAppends: true},
		"none":                   {},
	} {
		t.Run(name, func(t *testing.T) {
			sequence, calls := scheduleFixture(t, kernel, map[string]rpcHandler{"TailSequenceNumber": tail, "AppendManyForEventSources": manyOK()})
			entries, schedules := grantedAndExpiry("trial:vessel-1")

			_, err := sequence.AppendBatchWithSchedules(testContext(t), entries, schedules)
			if !errors.Is(err, faults.ErrUnsupported) || calls() != 0 {
				t.Fatalf("err=%v calls=%d", err, calls())
			}
		})
	}
}

func TestAppendBatchWithSchedulesRefusesInvalidArgumentsBeforeSending(t *testing.T) {
	due := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	expiry := func(key string) eventsequences.ScheduledEntry {
		return eventsequences.ScheduledEntry{Key: key, Due: due, Entry: eventsequences.Entry{Source: "vessel-1", Event: opened{"expired"}}}
	}
	granted := []eventsequences.Entry{{Source: "vessel-1", Event: opened{"granted"}}}
	for name, tc := range map[string]struct {
		entries   []eventsequences.Entry
		schedules []eventsequences.ScheduledEntry
	}{
		"no entries":      {nil, []eventsequences.ScheduledEntry{expiry("k")}},
		"a blank key":     {granted, []eventsequences.ScheduledEntry{expiry("  ")}},
		"a key twice":     {granted, []eventsequences.ScheduledEntry{expiry("k"), expiry("k")}},
		"no due time":     {granted, []eventsequences.ScheduledEntry{{Key: "k", Entry: eventsequences.Entry{Source: "vessel-1", Event: opened{"expired"}}}}},
		"no event source": {granted, []eventsequences.ScheduledEntry{{Key: "k", Due: due, Entry: eventsequences.Entry{Event: opened{"expired"}}}}},
	} {
		t.Run(name, func(t *testing.T) {
			sequence, calls := scheduleFixture(t, appendWithSchedulesKernel, map[string]rpcHandler{"TailSequenceNumber": tail, "AppendManyForEventSources": manyOK()})

			_, err := sequence.AppendBatchWithSchedules(testContext(t), tc.entries, tc.schedules)
			if !errors.Is(err, faults.ErrInvalidConfiguration) || calls() != 0 {
				t.Fatalf("err=%v calls=%d", err, calls())
			}
		})
	}
}
