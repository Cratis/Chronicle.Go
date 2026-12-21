// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/cratis/chronicle.go/internal/connection"
	"github.com/cratis/chronicle.go/internal/diagnostics"
	"github.com/cratis/chronicle.go/internal/observerruntime"
)

type observerStream interface{ Run(context.Context) error }
type observerPlan struct {
	id              string
	logger          *slog.Logger
	operation       string
	open            func(context.Context, *generation, func()) (observerStream, error) // The callback records a delivery.
	reportOpenError func(context.Context, error)                                       // Runs on the owned worker after readiness, without locks.
	current         func() bool                                                        // Checked with Client.mu held before admitting a run.
	oneShot         bool                                                               // Read-model changes have no durable cursor: never silently resume.
}

// observerRetry is how observer workers wait before reopening a stream that ended.
type observerRetry struct {
	wait    func(context.Context, time.Duration) error
	backoff func() *connection.ObservationBackoff
}

// newObserverBackoff returns a backoff with the defaults the .NET client uses.
func newObserverBackoff() *connection.ObservationBackoff {
	return connection.NewObservationBackoff(connection.ObservationBaseDelay, connection.ObservationMaxDelay, connection.ObservationHealthyStream, time.Now, rand.Float64)
}

type storeObservers struct {
	mu         sync.Mutex
	generation uint64 // Highest admitted generation.
	runs       map[string]*observerRun
	retired    map[string]map[*observerRun]struct{}
	removed    map[string]bool
	backoffs   map[string]*connection.ObservationBackoff // One per observer for the client's lifetime, as in .NET.
}
type observerRun struct {
	generation uint64
	cancel     context.CancelFunc
	ready      chan struct{}
	openError  error // Protected by storeObservers.mu.
	done       chan struct{}
}

// start retains isolated per-observer retry workers across registration calls.
// g.work or the registration worker pins admission before retirement joins observers.
func (s *storeObservers) start(ctx context.Context, g *generation, waitReady bool, plans []observerPlan, retry observerRetry) error {
	for _, plan := range plans {
		if err := ctx.Err(); err != nil {
			return err
		}
		run := s.ensureRun(g, plan, retry)
		if run == nil || !waitReady {
			continue
		}
		if err := s.waitReady(ctx, g, plan.id, run); err != nil {
			return err
		}
	}
	return nil
}

func (s *storeObservers) ensureRun(g *generation, plan observerPlan, retry observerRetry) *observerRun {
	// Retirement cancels the generation under Client.mu before joining its
	// observer group. An admission must add to the group before that cancellation.
	if g.client != nil {
		g.client.mu.Lock()
		defer g.client.mu.Unlock()
		if g.client.closed {
			return nil
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case g.ctx.Err() != nil, g.number < s.generation, s.removed[plan.id]:
		return nil
	case plan.current != nil && !plan.current():
		return nil
	}
	s.generation = g.number
	run := s.runs[plan.id]
	if run == nil || run.generation < g.number {
		s.retireRun(plan.id, run)
		runCtx, cancel := context.WithCancel(g.ctx)
		run = &observerRun{generation: g.number, cancel: cancel, ready: make(chan struct{}), done: make(chan struct{})}
		if s.runs == nil {
			s.runs = make(map[string]*observerRun)
		}
		s.runs[plan.id] = run
		g.observers.Add(1)
		go s.run(runCtx, g, plan, run, retry.wait, s.backoff(plan.id, retry))
	}
	return run
}

// retireRun retains an unfinished run until its worker exits. The caller holds s.mu.
func (s *storeObservers) retireRun(id string, run *observerRun) {
	if run == nil {
		return
	}
	select {
	case <-run.done:
	default:
		if s.retired == nil {
			s.retired = make(map[string]map[*observerRun]struct{})
		}
		if s.retired[id] == nil {
			s.retired[id] = make(map[*observerRun]struct{})
		}
		s.retired[id][run] = struct{}{}
	}
}

func (s *storeObservers) waitReady(ctx context.Context, g *generation, id string, run *observerRun) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-g.ctx.Done():
		return g.ctx.Err()
	case <-run.ready:
	}
	s.mu.Lock()
	err, removed := run.openError, s.removed[id]
	s.mu.Unlock()
	if err != nil && !removed {
		return fmt.Errorf("chronicle: observer %q subscription: %w", id, err)
	}
	return nil
}

// backoff returns the observer's backoff, which outlives generations so that
// its growth carries across reconnects. The caller holds s.mu.
func (s *storeObservers) backoff(id string, retry observerRetry) *connection.ObservationBackoff {
	backoff := s.backoffs[id]
	if backoff == nil {
		backoff = retry.backoff()
		if s.backoffs == nil {
			s.backoffs = make(map[string]*connection.ObservationBackoff)
		}
		s.backoffs[id] = backoff
	}
	return backoff
}

// run owns one observer's stream on one generation. A stream that ends is
// reopened after the observer's jittered, growing backoff; a stream the kernel
// rejects because it no longer knows the connection ends the generation
// instead, since only a new connection ID can recover. Only errors of the
// stream itself are classified: handler and replay-hook errors never are.
func (s *storeObservers) run(ctx context.Context, g *generation, plan observerPlan, run *observerRun, wait func(context.Context, time.Duration) error, backoff *connection.ObservationBackoff) {
	defer g.observers.Done()
	defer s.finishRun(plan, run)
	defer run.cancel()
	var ready sync.Once
	markReady := func(err error) {
		s.mu.Lock()
		run.openError = err
		ready.Do(func() { close(run.ready) })
		s.mu.Unlock()
	}
	defer ready.Do(func() { close(run.ready) })
	for ctx.Err() == nil {
		err := plan.runAttempt(ctx, g, backoff, markReady)
		if ctx.Err() != nil {
			return
		}
		if !plan.resubscribe(ctx, g, err) {
			return
		}
		if wait(ctx, backoff.Next()) != nil {
			return
		}
	}
}
func (s *storeObservers) finishRun(plan observerPlan, run *observerRun) {
	s.mu.Lock()
	id := plan.id
	// Preserve the terminal outcome of one-shot streams for this generation.
	if !plan.oneShot && s.runs[id] == run {
		delete(s.runs, id)
	}
	close(run.done)
	delete(s.retired[id], run)
	if len(s.retired[id]) == 0 {
		delete(s.retired, id)
	}
	s.mu.Unlock()
}

func (p observerPlan) runAttempt(ctx context.Context, g *generation, backoff *connection.ObservationBackoff, markReady func(error)) error {
	attempt, cancel := context.WithCancel(ctx)
	backoff.Opened()
	stream, err := p.open(attempt, g, backoff.Delivered)
	if ctx.Err() == nil {
		markReady(err)
		p.reportAttemptError(attempt, err)
	}
	if err == nil {
		err = stream.Run(attempt)
	}
	cancel()
	return err
}

func (p observerPlan) reportAttemptError(ctx context.Context, err error) {
	if err != nil && p.reportOpenError != nil {
		p.reportOpenError(ctx, err)
	}
}

func (p observerPlan) resubscribe(ctx context.Context, g *generation, err error) bool {
	if p.oneShot {
		// Startup errors remain on the ready barrier; after readiness a
		// best-effort watch failure must not poison unrelated reads/appends.
		// The stream reports its terminal outcome through its error handler.
		return false
	}
	if observerruntime.SessionLost(err) {
		diagnostics.Log(ctx, p.logger, slog.LevelWarn, "kernel no longer knows the connection; reconnecting", p.operation, "session_lost", err)
		g.loseSession(errors.Unwrap(err))
		return false
	}
	diagnostics.Log(ctx, p.logger, slog.LevelWarn, "observer stream ended; resubscribing", p.operation, "resubscribe", err)
	return true
}

func (s *storeObservers) unregister(ctx context.Context, id string) error {
	s.mu.Lock()
	if s.removed == nil {
		s.removed = make(map[string]bool)
	}
	s.removed[id] = true
	delete(s.backoffs, id)
	var runs []*observerRun
	if run := s.runs[id]; run != nil {
		runs = append(runs, run)
	}
	for run := range s.retired[id] {
		runs = append(runs, run)
	}
	s.mu.Unlock()
	for _, run := range runs {
		run.cancel()
	}
	for _, run := range runs {
		select {
		case <-run.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// stopRemovedRuns cancels current and retired runs without tombstoning the ID:
// a corrected runtime declaration may reuse it. The generation still joins them.
func (s *storeObservers) stopRemovedRuns(ids map[string]bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id := range ids {
		if run := s.runs[id]; run != nil {
			s.retireRun(id, run)
			run.cancel()
			delete(s.runs, id)
		}
		for run := range s.retired[id] {
			run.cancel()
		}
	}
}
