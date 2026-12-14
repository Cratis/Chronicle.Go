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

var scheduledKernel = &kernelcapability.Capabilities{ScheduledAppends: true}

func scheduleFixture(t *testing.T, kernel *kernelcapability.Capabilities, handlers map[string]rpcHandler) (*eventsequences.Sequence, func() int) {
	t.Helper()
	ended, err := events.Define[opened](events.WithID("opened"), events.WithTags("static"))
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := events.NewCatalog(ended.Descriptor())
	if err != nil {
		t.Fatal(err)
	}
	sequence, calls := kernelFixture(t, kernel, handlers, catalog, eventsequences.ConcurrencyPolicy{})
	return sequence, func() int { return int(calls.Load()) }
}

func scheduleOK(status sequences.ScheduleAppendStatus, revision int64, errs ...string) rpcHandler {
	return func(context.Context, any) (any, error) {
		return &sequences.CommandResult_ScheduleAppendResponse{IsAuthorized: true, Response: &sequences.ScheduleAppendResponse{Status: status, Revision: revision, Errors: errs}}, nil
	}
}

func TestScheduleAppendSendsTheKeyTheDueTimeAndTheEvent(t *testing.T) {
	due := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	occurred := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	var got *sequences.ScheduleAppendRequest
	sequence, calls := scheduleFixture(t, scheduledKernel, map[string]rpcHandler{"ScheduleAppend": func(_ context.Context, request any) (any, error) {
		got = request.(*sequences.ScheduleAppendRequest)
		return scheduleOK(sequences.ScheduleAppendStatus_Scheduled, 1)(nil, nil)
	}})

	result, err := sequence.ScheduleAppend(testContext(t), "trial:vessel-1", due, "vessel-1", opened{"later"}, eventsequences.WithTags("dynamic"), eventsequences.WithOccurred(occurred))
	if err != nil || result.Status != eventsequences.Scheduled || result.Revision != 1 || !result.IsScheduled() {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if calls() != 1 || got.EventStore != "store" || got.Namespace != "tenant" || got.EventSequenceId != "event-log" {
		t.Fatalf("calls=%d request=%v", calls(), got)
	}
	if got.Key != "trial:vessel-1" || got.Due.Value != "2026-12-15T10:00:00.0000000+00:00" || got.EventSourceId != "vessel-1" {
		t.Fatalf("request=%v", got)
	}
	if got.EventType.Id != "opened" || got.EventType.Generation != 1 || got.Content != `{"value":"later"}` {
		t.Fatalf("event=%v content=%s", got.EventType, got.Content)
	}
	if len(got.Tags) != 2 || got.Tags[0] != "static" || got.Tags[1] != "dynamic" {
		t.Fatalf("tags=%v", got.Tags)
	}
	if got.Occurred.Value != "2026-12-01T09:00:00.0000000+00:00" {
		t.Fatalf("occurred=%v", got.Occurred)
	}
}

func TestScheduleAppendReportsEveryOutcome(t *testing.T) {
	for _, tc := range []struct {
		wire      sequences.ScheduleAppendStatus
		status    eventsequences.ScheduleStatus
		scheduled bool
	}{
		{sequences.ScheduleAppendStatus_AlreadyScheduled, eventsequences.AlreadyScheduled, true},
		{sequences.ScheduleAppendStatus_SCHEDULE_APPEND_STATUS_Delivering, eventsequences.ScheduleDelivering, false},
		{sequences.ScheduleAppendStatus_Rejected, eventsequences.ScheduleRejected, false},
	} {
		sequence, _ := scheduleFixture(t, scheduledKernel, map[string]rpcHandler{"ScheduleAppend": scheduleOK(tc.wire, 0, "not registered")})
		result, err := sequence.ScheduleAppend(testContext(t), "k", time.Now(), "s", opened{"x"})
		if err != nil || result.Status != tc.status || result.IsScheduled() != tc.scheduled || len(result.Errors) != 1 || result.Errors[0] != "not registered" {
			t.Fatalf("%v: result=%+v err=%v", tc.wire, result, err)
		}
	}
}

func TestScheduleAppendRefusesAKernelWithoutTheCapabilityBeforeSending(t *testing.T) {
	sequence, calls := scheduleFixture(t, &kernelcapability.Capabilities{}, map[string]rpcHandler{"ScheduleAppend": scheduleOK(sequences.ScheduleAppendStatus_Scheduled, 1)})
	ctx := testContext(t)

	if _, err := sequence.ScheduleAppend(ctx, "k", time.Now(), "s", opened{"x"}); !errors.Is(err, faults.ErrUnsupported) {
		t.Fatalf("schedule err=%v", err)
	}
	if _, err := sequence.CancelScheduledAppend(ctx, "k"); !errors.Is(err, faults.ErrUnsupported) {
		t.Fatalf("cancel err=%v", err)
	}
	if _, _, err := sequence.GetScheduledAppend(ctx, "k"); !errors.Is(err, faults.ErrUnsupported) {
		t.Fatalf("get err=%v", err)
	}
	if _, err := sequence.GetScheduledAppends(ctx, eventsequences.ScheduledAppendsQuery{}); !errors.Is(err, faults.ErrUnsupported) {
		t.Fatalf("list err=%v", err)
	}
	if calls() != 0 {
		t.Fatalf("calls=%d; nothing may be sent", calls())
	}
}

func TestScheduleAppendRefusesInvalidInputBeforeSending(t *testing.T) {
	sequence, calls := scheduleFixture(t, scheduledKernel, map[string]rpcHandler{"ScheduleAppend": scheduleOK(sequences.ScheduleAppendStatus_Scheduled, 1)})
	ctx := testContext(t)
	due := time.Now()

	for name, run := range map[string]func() error{
		"blank key":   func() error { _, err := sequence.ScheduleAppend(ctx, "  ", due, "s", opened{"x"}); return err },
		"blank event": func() error { _, err := sequence.ScheduleAppend(ctx, "k", due, " ", opened{"x"}); return err },
		"no due time": func() error { _, err := sequence.ScheduleAppend(ctx, "k", time.Time{}, "s", opened{"x"}); return err },
		"a scope": func() error {
			_, err := sequence.ScheduleAppend(ctx, "k", due, "s", opened{"x"}, eventsequences.WithScope(eventsequences.Scope{Expectation: eventsequences.NoCheck()}))
			return err
		},
	} {
		if err := run(); !errors.Is(err, faults.ErrInvalidConfiguration) {
			t.Fatalf("%s: err=%v", name, err)
		}
	}
	if _, err := sequence.ScheduleAppend(ctx, "k", due, "s", struct{ Unregistered int }{1}); err == nil {
		t.Fatal("an unregistered event was accepted")
	}
	if calls() != 0 {
		t.Fatalf("calls=%d; nothing may be sent", calls())
	}
}

func TestScheduleAppendReportsAFailureAfterDispatchAsAnUnknownOutcome(t *testing.T) {
	sequence, _ := scheduleFixture(t, scheduledKernel, map[string]rpcHandler{"ScheduleAppend": func(context.Context, any) (any, error) {
		return nil, errors.New("connection lost")
	}})

	_, err := sequence.ScheduleAppend(testContext(t), "k", time.Now(), "s", opened{"x"})

	var unknown *eventsequences.OutcomeUnknownError
	if !errors.As(err, &unknown) {
		t.Fatalf("err=%v", err)
	}
}

func TestCancelScheduledAppendReportsEveryOutcome(t *testing.T) {
	for _, tc := range []struct {
		wire      sequences.CancelScheduledAppendStatus
		status    eventsequences.CancelStatus
		cancelled bool
	}{
		{sequences.CancelScheduledAppendStatus_CANCEL_SCHEDULED_APPEND_STATUS_Cancelled, eventsequences.Cancelled, true},
		{sequences.CancelScheduledAppendStatus_NotFound, eventsequences.CancelNotFound, false},
		{sequences.CancelScheduledAppendStatus_CANCEL_SCHEDULED_APPEND_STATUS_Delivered, eventsequences.CancelDelivered, false},
		{sequences.CancelScheduledAppendStatus_CANCEL_SCHEDULED_APPEND_STATUS_Delivering, eventsequences.CancelDelivering, false},
		{sequences.CancelScheduledAppendStatus_CANCEL_SCHEDULED_APPEND_STATUS_Failed, eventsequences.CancelFailed, false},
		{sequences.CancelScheduledAppendStatus_AlreadyCancelled, eventsequences.AlreadyCancelled, true},
	} {
		var got *sequences.CancelScheduledAppendRequest
		sequence, _ := scheduleFixture(t, scheduledKernel, map[string]rpcHandler{"CancelScheduledAppend": func(_ context.Context, request any) (any, error) {
			got = request.(*sequences.CancelScheduledAppendRequest)
			return &sequences.CommandResult_CancelScheduledAppendResponse{IsAuthorized: true, Response: &sequences.CancelScheduledAppendResponse{Status: tc.wire}}, nil
		}})

		result, err := sequence.CancelScheduledAppend(testContext(t), "trial:vessel-1")

		if err != nil || result.Status != tc.status || result.IsCancelled() != tc.cancelled {
			t.Fatalf("%v: result=%+v err=%v", tc.wire, result, err)
		}
		if got.Key != "trial:vessel-1" || got.EventSequenceId != "event-log" || got.EventStore != "store" || got.Namespace != "tenant" {
			t.Fatalf("request=%v", got)
		}
	}
}

func scheduleSnapshot(state sequences.ScheduledAppendState, sequenceNumber uint64) *sequences.ScheduledAppendSnapshotResponse {
	return &sequences.ScheduledAppendSnapshotResponse{
		Key: "trial:vessel-1", Revision: 2, EventSourceId: "vessel-1", EventType: "opened+1", State: state, Attempts: 1,
		Due:            &sequences.SerializableDateTimeOffset{Value: "2026-12-15T10:00:00.0000000+00:00"},
		ScheduledAt:    &sequences.SerializableDateTimeOffset{Value: "2026-12-01T10:00:00.0000000+00:00"},
		EndedAt:        &sequences.SerializableDateTimeOffset{Value: "2026-12-15T10:00:01.0000000+00:00"},
		SequenceNumber: sequenceNumber, LastError: "",
	}
}

func TestGetScheduledAppendConvertsADeliveredSchedule(t *testing.T) {
	sequence, _ := scheduleFixture(t, scheduledKernel, map[string]rpcHandler{"GetScheduledAppend": func(context.Context, any) (any, error) {
		return &sequences.QueryResult_ScheduledAppendSnapshotResponse{IsAuthorized: true, Data: scheduleSnapshot(sequences.ScheduledAppendState_SCHEDULED_APPEND_STATE_Delivered, 42)}, nil
	}})

	schedule, found, err := sequence.GetScheduledAppend(testContext(t), "trial:vessel-1")

	if err != nil || !found {
		t.Fatalf("found=%v err=%v", found, err)
	}
	if schedule.Key != "trial:vessel-1" || schedule.Revision != 2 || schedule.State != eventsequences.ScheduleDelivered || schedule.SourceID != "vessel-1" {
		t.Fatalf("schedule=%+v", schedule)
	}
	if !schedule.Due.Equal(time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)) || !schedule.EndedAt.Equal(time.Date(2026, 12, 15, 10, 0, 1, 0, time.UTC)) || schedule.SequenceNumber != 42 {
		t.Fatalf("schedule=%+v", schedule)
	}
	if !schedule.NextAttempt.IsZero() || schedule.LastError != "" {
		t.Fatalf("schedule=%+v", schedule)
	}
}

func TestGetScheduledAppendReportsAnUnknownKeyAndGivesAnUndeliveredScheduleNoSequenceNumber(t *testing.T) {
	sequence, _ := scheduleFixture(t, scheduledKernel, map[string]rpcHandler{"GetScheduledAppend": func(_ context.Context, request any) (any, error) {
		if request.(*sequences.GetScheduledAppendRequest).Key == "unknown" {
			return &sequences.QueryResult_ScheduledAppendSnapshotResponse{IsAuthorized: true}, nil
		}
		return &sequences.QueryResult_ScheduledAppendSnapshotResponse{IsAuthorized: true, Data: scheduleSnapshot(sequences.ScheduledAppendState_SCHEDULED_APPEND_STATE_Pending, 0)}, nil
	}})
	ctx := testContext(t)

	if _, found, err := sequence.GetScheduledAppend(ctx, "unknown"); err != nil || found {
		t.Fatalf("found=%v err=%v", found, err)
	}
	pending, found, err := sequence.GetScheduledAppend(ctx, "known")
	if err != nil || !found || pending.State != eventsequences.SchedulePending || pending.SequenceNumber != 0 {
		t.Fatalf("pending=%+v found=%v err=%v", pending, found, err)
	}
}

func TestGetScheduledAppendsNarrowsBySourceStateAndLimit(t *testing.T) {
	var requests []*sequences.GetScheduledAppendsRequest
	sequence, _ := scheduleFixture(t, scheduledKernel, map[string]rpcHandler{"GetScheduledAppends": func(_ context.Context, request any) (any, error) {
		requests = append(requests, request.(*sequences.GetScheduledAppendsRequest))
		return &sequences.QueryResult_IEnumerable_ScheduledAppendSnapshotResponse{IsAuthorized: true, Data: []*sequences.ScheduledAppendSnapshotResponse{scheduleSnapshot(sequences.ScheduledAppendState_SCHEDULED_APPEND_STATE_Pending, 0)}}, nil
	}})
	ctx := testContext(t)

	schedules, err := sequence.GetScheduledAppends(ctx, eventsequences.ScheduledAppendsQuery{SourceID: "vessel-1", State: eventsequences.ScheduleFailed, Limit: 5})
	if err != nil || len(schedules) != 1 || schedules[0].Key != "trial:vessel-1" {
		t.Fatalf("schedules=%+v err=%v", schedules, err)
	}
	if _, err := sequence.GetScheduledAppends(ctx, eventsequences.ScheduledAppendsQuery{}); err != nil {
		t.Fatal(err)
	}
	narrowed, everything := requests[0], requests[1]
	if narrowed.EventSourceId != "vessel-1" || narrowed.State != sequences.ScheduledAppendStateFilter_SCHEDULED_APPEND_STATE_FILTER_Failed || narrowed.Limit != 5 {
		t.Fatalf("narrowed=%v", narrowed)
	}
	if everything.EventSourceId != "" || everything.State != sequences.ScheduledAppendStateFilter_Any || everything.Limit != 0 {
		t.Fatalf("everything=%v", everything)
	}
	if _, err := sequence.GetScheduledAppends(ctx, eventsequences.ScheduledAppendsQuery{State: "bogus"}); !errors.Is(err, faults.ErrInvalidConfiguration) {
		t.Fatalf("err=%v", err)
	}
}
