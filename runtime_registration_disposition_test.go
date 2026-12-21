// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/cratis/chronicle.go/constraints"
	contracts "github.com/cratis/chronicle.go/contracts/events/constraints"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type constraintAdditionResult struct {
	ConstraintRegistration
	err error
}

func addConstraintAsync(ctx context.Context, store *EventStore, definition constraints.Definition) <-chan constraintAdditionResult {
	done := make(chan constraintAdditionResult, 1)
	go func() {
		result, err := store.RegisterConstraint(ctx, definition)
		done <- constraintAdditionResult{result, err}
	}()
	return done
}

func pauseRuntimeConstraint(kernel *supervisedKernel, code codes.Code) (<-chan struct{}, func()) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	kernel.registerConstraints = func(ctx context.Context, req *contracts.RegisterConstraintsRequest) error {
		if !slices.ContainsFunc(req.Constraints, func(c *contracts.Constraint) bool { return c.Name == "paused" }) {
			return nil
		}
		once.Do(func() { close(entered) })
		select {
		case <-release:
			return status.Error(code, "runtime disposition")
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return entered, func() { close(release) }
}

func TestRuntimeConstraintRefusalRollsBackOnlyAttemptedSubmission(t *testing.T) {
	kernel := runtimeKernel()
	entered, release := pauseRuntimeConstraint(kernel, codes.InvalidArgument)
	pause := kernel.registerConstraints
	requests := recordConstraintRequests(kernel)
	record := kernel.registerConstraints
	kernel.registerConstraints = func(ctx context.Context, req *contracts.RegisterConstraintsRequest) error {
		if err := record(ctx, req); err != nil {
			return err
		}
		return pause(ctx, req)
	}
	_, ctx, store, event := runtimeConstraintStore(t, kernel)
	first := addConstraintAsync(ctx, store, runtimeEmailConstraint(t, "paused", event))
	awaitSignal(t, ctx, entered)
	store.client.mu.Lock()
	changed := store.definitions.changed
	store.client.mu.Unlock()
	later := addConstraintAsync(ctx, store, runtimeEmailConstraint(t, "later", event))
	awaitSignal(t, ctx, changed)
	release()

	a, b := receiveOpening(t, ctx, first), receiveOpening(t, ctx, later)
	requirePermanentRuntimeRefusal(t, a.Published, a.Outcome, a.err, "constraints", codes.InvalidArgument)
	requireRuntimeConstraintSuccess(t, b.ConstraintRegistration, b.err)
	if err := b.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if got := runtimeConstraintNames(store.Constraints()); !slices.Equal(got, []string{"startup", "later"}) {
		t.Fatal(got)
	}
	requireRuntimeAppend(t, ctx, store, EmailReserved{})
	requireConstraintRequest(t, ctx, requests, "startup")
	requireConstraintRequest(t, ctx, requests, "startup", "paused")
	requireConstraintRequest(t, ctx, requests, "startup", "later")
	if len(requests) != 0 {
		t.Fatal("unexpected extra constraint submission")
	}
}

func TestRuntimeConstraintCanceledAdditionReportsDisposition(t *testing.T) {
	for _, tc := range []struct {
		name string
		code codes.Code
	}{
		{"acknowledged", codes.OK},
		{"rolled back", codes.InvalidArgument},
		{"closed", codes.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kernel := runtimeKernel()
			entered, release := pauseRuntimeConstraint(kernel, tc.code)
			client, ctx, store, event := runtimeConstraintStore(t, kernel)
			attempt, cancel := context.WithCancel(ctx)
			defer cancel()
			done := addConstraintAsync(attempt, store, runtimeEmailConstraint(t, "paused", event))
			awaitSignal(t, ctx, entered)
			cancel()
			got := receiveOpening(t, ctx, done)
			if !got.Published || !errors.Is(got.err, context.Canceled) {
				t.Fatalf("registration = %+v, %v", got.ConstraintRegistration, got.err)
			}
			if err := got.Wait(attempt); !errors.Is(err, context.Canceled) {
				t.Fatalf("pending wait = %v", err)
			}
			if tc.code == codes.Canceled {
				if err := client.CloseContext(ctx); err != nil {
					t.Fatal(err)
				}
				if err := got.Wait(ctx); !errors.Is(err, ErrClosed) {
					t.Fatalf("closed wait = %v", err)
				}
				return
			}
			release()
			err := got.Wait(ctx)
			if tc.code == codes.OK {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			var refusal *RegistrationError
			if !errors.As(err, &refusal) || status.Code(err) != tc.code || slices.Contains(runtimeConstraintNames(store.Constraints()), "paused") {
				t.Fatalf("disposition = %v, constraints = %v", err, runtimeConstraintNames(store.Constraints()))
			}
			requireReducerWait(t, ctx, store) // A successful replacement pass does not change this receipt.
			refusal.Outcome.Artifacts[0].Failure = nil
			if err = got.Wait(ctx); !errors.As(err, &refusal) || status.Code(refusal.Outcome.Artifacts[0].Failure) != tc.code {
				t.Fatal("receipt exposed mutable outcome", err)
			}
		})
	}
}

func TestRuntimeRegistrationWaitWithoutPublication(t *testing.T) {
	var store *EventStore
	refused, err := store.RegisterConstraint(t.Context(), constraints.Definition{})
	if !errors.Is(err, ErrInvalidConfiguration) {
		t.Fatal(err)
	}
	for _, result := range []interface{ Wait(context.Context) error }{
		ConstraintRegistration{}, ProjectionRegistration{}, ReactorRegistration{}, ReducerRegistration{}, refused,
	} {
		if err := result.Wait(t.Context()); !errors.Is(err, ErrNotPublished) {
			t.Errorf("%T.Wait = %v", result, err)
		}
	}
}

func TestRuntimeReactorWaitDoesNotRequireOpeningInBranchWithoutOptIn(t *testing.T) {
	_, ctx, origin, _, _ := runtimeReactorClient(t)
	branch := &Branch{owner: origin.Branches(), name: "probe", namespace: "n~o~b"}
	store, err := branch.EventStore(ctx)
	if err != nil {
		t.Fatal(err)
	}
	result, err := store.RegisterReactor(ctx, runtimeReactor(t, "not-admitted"))
	if err != nil || !result.Published || !result.Outcome.IsSuccess() {
		t.Fatalf("result=%+v, error=%v; want successful publication", result, err)
	}
	// Already settled: there is nothing to wait for, even with a canceled context.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := result.Wait(canceled); err != nil {
		t.Fatalf("branch disposition = %v", err)
	}
}
