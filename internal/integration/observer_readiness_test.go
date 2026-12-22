//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"context"
	"math"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	contracts "github.com/cratis/chronicle.go/contracts/observation"
)

// eventLogStatisticsObservers are the kernel-owned event-log observers every
// store has (on 19.123 the global statistics observer stays
// disconnected, so it is not awaited). They observe all event types, so they
// share the test's partitions.
var eventLogStatisticsObservers = []string{"$system.statistics.event-types"}

// awaitObserversObserving waits until each named event-log observer has a live
// subscription in the kernel's observing state (running state Active).
//
// WaitForRegistration only proves that client reactor and reducer streams are
// open; the kernel subscribes those observers asynchronously afterwards. Kernel
// 19.32.3 fixed dropped live delivery after a first-subscription catch-up
// (https://github.com/Cratis/Chronicle/issues/4558), so most tests append right
// after registration. The explicit-reconnect cache test keeps this wait so its
// appends exercise live delivery; its reactor redelivery after reconnect came
// from a cut before the reactor result reached the kernel (see
// awaitReactorHandled and https://github.com/Cratis/Chronicle.Go/issues/85).
// It polls server state; it does not retry or relax any assertion.
func awaitObserversObserving(t *testing.T, f *kernelFixture, namespace chronicle.Namespace, ids ...string) {
	t.Helper()
	client := contracts.NewObserversClient(f.conn)
	pending := append([]string(nil), ids...)
	last := make(map[string]*contracts.ObserverInformation, len(ids))
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		remaining := pending[:0]
		for _, id := range pending {
			info, err := client.GetObserverInformation(f.ctx, &contracts.GetObserverInformationRequest{EventStore: string(f.storeName), Namespace: string(namespace), EventSequenceId: "event-log", ObserverId: id})
			if err != nil {
				t.Fatalf("observer %s readiness: %v", id, err)
			}
			last[id] = info
			if !info.GetIsSubscribed() || info.GetRunningState() != contracts.ObserverRunningState_Active || info.GetEventSequenceId() != "event-log" {
				remaining = append(remaining, id)
			}
		}
		if pending = remaining; len(pending) == 0 {
			return
		}
		select {
		case <-f.ctx.Done():
			for _, id := range pending {
				t.Logf("observer %s not observing: %v", id, last[id])
			}
			t.Fatalf("observers did not reach the observing state before appends: %v", f.ctx.Err())
		case <-ticker.C:
		}
	}
}

// logObserverPending logs what a timed-out delivery wait was still waiting
// for: the kernel's observer progress, its failed partitions and the store's
// jobs. Next <= Tail on an active, subscribed observer with no failed
// partition means the kernel still holds undelivered events; a catch-up job
// that failed to start (Chronicle.Go#235) shows up in the job list. It uses a
// fresh bound so it still reports after the fixture deadline expired.
func logObserverPending(t *testing.T, f *kernelFixture, store *chronicle.EventStore, id string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(f.ctx), 5*time.Second)
	defer cancel()
	info, err := contracts.NewObserversClient(f.conn).GetObserverInformation(ctx, &contracts.GetObserverInformationRequest{EventStore: string(f.storeName), Namespace: string(store.Namespace()), EventSequenceId: "event-log", ObserverId: id})
	if err != nil {
		t.Logf("observer %s in %s/%s: %v", id, f.storeName, store.Namespace(), err)
	} else {
		// The kernel reports an unavailable tail as the maximum sequence number.
		tail := info.GetTailEventSequenceNumber()
		pending := tail != math.MaxUint64 && info.GetNextEventSequenceNumber() <= tail
		t.Logf("observer %s in %s/%s: running=%v subscribed=%t next=%d lastHandled=%d tail=%d handled=%d pending=%t", id, f.storeName, store.Namespace(), info.GetRunningState(), info.GetIsSubscribed(), info.GetNextEventSequenceNumber(), info.GetLastHandledEventSequenceNumber(), info.GetTailEventSequenceNumber(), info.GetHandledEventCount(), pending)
	}
	failures, err := contracts.NewFailedPartitionsClient(f.conn).GetFailedPartitions(ctx, &contracts.GetFailedPartitionsRequest{EventStore: string(f.storeName), Namespace: string(store.Namespace()), ObserverId: id})
	t.Logf("observer %s failed partitions=%v err=%v", id, failures, err)
	jobs, err := store.Jobs().List(ctx)
	t.Logf("jobs count=%d err=%v", len(jobs), err)
	for _, job := range jobs {
		t.Logf("job id=%s type=%s status=%v changes=%v", job.ID(), job.Type(), job.Status(), job.StatusChanges())
	}
}
