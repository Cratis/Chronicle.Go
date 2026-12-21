// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"testing"
	"time"
)

func testObserverGeneration(t *testing.T, number uint64) (*generation, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	g := &generation{number: number, ctx: ctx}
	t.Cleanup(func() {
		cancel()
		g.observers.Wait()
	})
	return g, cancel
}

func TestStoreObserversNewerFirstThenStaleCannotStore(t *testing.T) {
	s := &storeObservers{}
	newer, _ := testObserverGeneration(t, 2)
	older, _ := testObserverGeneration(t, 1)
	plan := observerPlan{id: "observer", open: func(ctx context.Context, _ *generation, _ func()) (observerStream, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	retry := observerRetry{backoff: newObserverBackoff}
	current := s.ensureRun(newer, plan, retry)
	if got := s.ensureRun(older, plan, retry); got != nil {
		t.Error("stale generation started a run")
	}
	if got := s.ensureRun(newer, plan, retry); got != current {
		t.Error("stale generation displaced the current run")
	}
}

func TestStoreObserversStaleOpenCompletingAfterNewerCannotReplace(t *testing.T) {
	s := &storeObservers{}
	older, _ := testObserverGeneration(t, 1)
	newer, _ := testObserverGeneration(t, 2)
	entered, release := make(chan struct{}), make(chan struct{})
	plan := observerPlan{id: "observer", open: func(ctx context.Context, g *generation, _ func()) (observerStream, error) {
		if g == older {
			close(entered)
			<-release
			return nil, context.Canceled
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	retry := observerRetry{backoff: newObserverBackoff, wait: func(context.Context, time.Duration) error {
		return context.Canceled
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	stale := s.ensureRun(older, plan, retry)
	select {
	case <-entered:
	case <-ctx.Done():
		close(release)
		t.Fatal(ctx.Err())
	}
	current := s.ensureRun(newer, plan, retry)
	close(release)
	awaitSignal(t, ctx, stale.done)
	stalePlan := plan
	stalePlan.open = func(ctx context.Context, _ *generation, _ func()) (observerStream, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if got := s.ensureRun(older, stalePlan, retry); got != nil {
		t.Error("stale generation started another run after exiting")
	}
	if got := s.ensureRun(newer, plan, retry); got != current {
		t.Error("stale completion displaced the current run")
	}
}

func TestStoreObserversRetiredGenerationRefused(t *testing.T) {
	s := &storeObservers{}
	g, cancel := testObserverGeneration(t, 1)
	cancel()
	if run := s.ensureRun(g, observerPlan{id: "observer"}, observerRetry{backoff: newObserverBackoff}); run != nil {
		t.Fatal("retired generation stored a run")
	}
}
