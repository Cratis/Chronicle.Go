//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"testing"
	"time"

	"github.com/cratis/chronicle.go/eventsequences"
)

func TestKernelCommitsScheduledAppendsWithTheEvents(t *testing.T) {
	ctx, sequence := batchFixture(t)
	due := time.Now().UTC().Add(4 * time.Second)

	result, err := sequence.AppendBatchWithSchedules(ctx,
		[]eventsequences.Entry{{Source: "vessel-1", Event: BatchOpened{"granted"}}},
		[]eventsequences.ScheduledEntry{{Key: "trial:vessel-1", Due: due, Entry: eventsequences.Entry{Source: "vessel-1", Event: BatchChanged{"expired"}}}})
	if err != nil || result.Disposition != eventsequences.Committed || len(result.Schedules) != 1 || !result.Schedules[0].IsScheduled() {
		t.Fatalf("append with schedules: %+v %v", result, err)
	}
	snapshot, found, err := sequence.GetScheduledAppend(ctx, "trial:vessel-1")
	if err != nil || !found || snapshot.State != eventsequences.SchedulePending {
		t.Fatalf("pending schedule: %+v %v %v", snapshot, found, err)
	}

	// The scheduled event is appended by the kernel, with nobody calling it.
	deadline := time.Now().Add(60 * time.Second)
	for {
		loaded, readErr := sequence.ReadFrom(ctx, 0, eventsequences.FromFilter{})
		if readErr != nil {
			t.Fatal(readErr)
		}
		if len(loaded) == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the scheduled event was never appended: %d events", len(loaded))
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func TestKernelRefusesTheWholeAppendWhenAScheduleIsRefused(t *testing.T) {
	ctx, sequence := batchFixture(t)

	result, err := sequence.AppendBatchWithSchedules(ctx,
		[]eventsequences.Entry{{Source: "vessel-2", Event: BatchOpened{"granted"}}},
		[]eventsequences.ScheduledEntry{{Key: string(make([]byte, 400)), Due: time.Now().UTC().Add(time.Hour), Entry: eventsequences.Entry{Source: "vessel-2", Event: BatchChanged{"expired"}}}})
	if err != nil || result.Disposition != eventsequences.Rejected || len(result.Errors) == 0 || result.Errors[0] != eventsequences.SchedulesRefused {
		t.Fatalf("refused schedule: %+v %v", result, err)
	}
	has, err := sequence.HasEvents(ctx, "vessel-2")
	if err != nil || has {
		t.Fatalf("the events must not be appended: %v %v", has, err)
	}
}
