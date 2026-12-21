// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/cratis/chronicle.go/constraints"
	contracts "github.com/cratis/chronicle.go/contracts/events/constraints"
	reactorcontracts "github.com/cratis/chronicle.go/contracts/observation/reactors"
	"google.golang.org/grpc"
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

func TestRuntimeReactorRegisteredFromBranchWaitsForEligibleOpen(t *testing.T) {
	registry, _ := projectionRegistry(t)
	kernel := runtimeKernel()
	server := &openingReactorServer{registered: make(chan *reactorcontracts.RegisterReactor, 1)}
	kernel.reactors = server
	var reject atomic.Bool
	var refusals atomic.Int32
	reject.Store(true)
	kernel.streamInterceptor = func(ctx context.Context, desc *grpc.StreamDesc, conn *grpc.ClientConn, method string, streamer grpc.Streamer, options ...grpc.CallOption) (grpc.ClientStream, error) {
		if method == reactorcontracts.Reactors_Observe_FullMethodName && reject.Load() {
			refusals.Add(1)
			return nil, status.Error(codes.InvalidArgument, "refused")
		}
		return streamer(ctx, desc, conn, method, options...)
	}
	_, ctx, origin := runtimeReducerStore(t, registry, kernel)
	branch := &Branch{owner: origin.Branches(), name: "probe", namespace: "n~o~b"}
	store, err := branch.EventStore(ctx)
	if err != nil {
		t.Fatal(err)
	}
	declaration := runtimeReactor(t, "not-admitted")
	result, err := store.RegisterReactor(ctx, declaration)
	if err != nil || !result.Published || !result.Outcome.IsSuccess() {
		t.Fatalf("branch registration = %+v, %v; want successful publication", result, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := result.Wait(canceled); !errors.Is(err, context.Canceled) {
		t.Errorf("before main opens, receipt error = %v; want context.Canceled", err)
	}
	if got := refusals.Load(); got != 0 {
		t.Fatalf("branch attempted %d reactor openings without opt-in", got)
	}
	// Main can finish on the replacement snapshot after the failed attempt.
	if _, err := origin.WaitForRegistration(ctx); err != nil && status.Code(err) != codes.InvalidArgument {
		t.Fatal(err)
	}
	if refusals.Load() == 0 {
		t.Fatal("main did not attempt to open the reactor")
	}
	var rollback *RegistrationError
	if err := result.Wait(ctx); !errors.As(err, &rollback) || status.Code(err) != codes.InvalidArgument {
		t.Errorf("after main refuses, receipt error = %v; want RegistrationError with InvalidArgument", err)
	}
	reject.Store(false)
	replacement, err := origin.RegisterReactor(ctx, declaration)
	if err != nil || !replacement.Published {
		t.Fatalf("registering the rolled-back reactor again = %+v, %v", replacement, err)
	}
}
