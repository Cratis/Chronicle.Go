// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package transactions_test

import (
	"context"
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/cratis/chronicle.go/contracts/sequences"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/internal/kernelcapability"
)

var schedulingKernel = &kernelcapability.Capabilities{ScheduledAppends: true, AppendWithSchedules: true}

func expiry(key, value string) eventsequences.ScheduledEntry {
	return eventsequences.ScheduledEntry{Key: key, Due: time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC), Entry: eventsequences.Entry{Source: events.SourceID("A"), Event: changed{Value: value}}}
}

func scheduled() *sequences.CommandResult_AppendManyResponse {
	response := success(1)
	response.Response.Schedules = []*sequences.ScheduleAppendResult{{Status: sequences.ScheduleAppendStatus_Scheduled, Revision: 1}}
	return response
}

func TestStagedSchedulesCommitWithTheEventsInOneAppend(t *testing.T) {
	var got *sequences.AppendManyForEventSourcesRequest
	ctx, sequence, calls := fixtureOn(t, schedulingKernel, func(_ context.Context, request any) (any, error) {
		got = request.(*sequences.AppendManyForEventSourcesRequest)
		return scheduled(), nil
	})
	unit, owner := begin(t, ctx, sequence)
	stage(t, ctx, unit, "A", "granted")
	if err := unit.StageSchedules(ctx, expiry("trial", "first")); err != nil {
		t.Fatal(err)
	}
	if err := unit.StageSchedules(ctx, expiry("trial", "second")); err != nil {
		t.Fatal(err)
	}

	result, err := owner.Commit(ctx)
	if err != nil || result.Disposition != eventsequences.Committed {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if calls.Load() != 1 || len(got.Events) != 1 || len(got.Schedules) != 1 {
		t.Fatalf("calls=%d request=%v", calls.Load(), got)
	}
	if got.Schedules[0].Key != "trial" || got.Schedules[0].Event.Content != `{"value":"second"}` {
		t.Fatalf("the last staging of a key must win: %v", got.Schedules[0])
	}
}

func TestConcurrentStageSchedulesKeepsReplacementForAnotherKey(t *testing.T) {
	preparing := make(chan struct{})
	resume, release := context.WithCancel(t.Context())
	defer release()
	var ctx context.Context
	ctx, sequence, _ := fixtureOn(t, schedulingKernel, func(_ context.Context, request any) (any, error) {
		schedules := request.(*sequences.AppendManyForEventSourcesRequest).Schedules
		got := make(map[string]string, len(schedules))
		for _, schedule := range schedules {
			got[schedule.Key] = schedule.Event.Content
		}
		want := map[string]string{"trial": `{"value":"replacement"}`, "renewal": `{"value":"new"}`}
		if len(schedules) != len(want) || !maps.Equal(got, want) {
			t.Errorf("committed schedules = %v, want %v", got, want)
		}
		return scheduled(), nil
	}, events.WithSubjectResolver(func(event changed) (events.Subject, bool) {
		if event.Value == "new" {
			close(preparing)
			select {
			case <-resume.Done():
			case <-ctx.Done():
			}
		}
		return "", false
	}))
	unit, owner := begin(t, ctx, sequence)
	stage(t, ctx, unit, "A", "granted")
	if err := unit.StageSchedules(ctx, expiry("trial", "original")); err != nil {
		t.Fatal(err)
	}

	finished := make(chan struct{})
	var stageErr error
	go func() {
		defer close(finished)
		stageErr = unit.StageSchedules(ctx, expiry("renewal", "new"))
	}()
	defer func() {
		release()
		<-finished
	}()
	select {
	case <-preparing:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := unit.StageSchedules(ctx, expiry("trial", "replacement")); err != nil {
		t.Fatal(err)
	}
	release()
	<-finished
	if stageErr != nil {
		t.Fatal(stageErr)
	}

	if result, err := owner.Commit(ctx); err != nil || result.Disposition != eventsequences.Committed {
		t.Fatalf("result=%+v err=%v", result, err)
	}
}

func TestStagedSchedulesNeedAKernelThatCommitsThemTogetherAndSendNothing(t *testing.T) {
	ctx, sequence, calls := fixtureOn(t, &kernelcapability.Capabilities{ScheduledAppends: true}, func(context.Context, any) (any, error) { return scheduled(), nil })
	unit, owner := begin(t, ctx, sequence)
	stage(t, ctx, unit, "A", "granted")
	if err := unit.StageSchedules(ctx, expiry("trial", "later")); err != nil {
		t.Fatal(err)
	}

	_, err := owner.Commit(ctx)
	if !errors.Is(err, faults.ErrUnsupported) || calls.Load() != 0 {
		t.Fatalf("err=%v calls=%d", err, calls.Load())
	}
}

func TestStagedSchedulesWithoutEventsAreRefusedAndSendNothing(t *testing.T) {
	ctx, sequence, calls := fixtureOn(t, schedulingKernel, func(context.Context, any) (any, error) { return scheduled(), nil })
	unit, owner := begin(t, ctx, sequence)
	if err := unit.StageSchedules(ctx, expiry("trial", "later")); err != nil {
		t.Fatal(err)
	}

	_, err := owner.Commit(ctx)
	if !errors.Is(err, faults.ErrInvalidConfiguration) || calls.Load() != 0 {
		t.Fatalf("err=%v calls=%d", err, calls.Load())
	}
}

func TestStagedSchedulesAreValidatedWhenStaged(t *testing.T) {
	ctx, sequence, _ := fixtureOn(t, schedulingKernel, func(context.Context, any) (any, error) { return scheduled(), nil })
	unit, _ := begin(t, ctx, sequence)

	if err := unit.StageSchedules(ctx, expiry("  ", "later")); !errors.Is(err, faults.ErrInvalidConfiguration) {
		t.Fatalf("a blank key: %v", err)
	}
	if err := unit.StageSchedules(ctx, expiry("k", "a"), expiry("k", "b")); !errors.Is(err, faults.ErrInvalidConfiguration) {
		t.Fatalf("a key twice in one staging: %v", err)
	}
}
