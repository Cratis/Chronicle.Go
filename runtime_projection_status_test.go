// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	contracts "github.com/cratis/chronicle.go/contracts/projections"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/readmodels"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// A successful identical submission is deduplicated, leaving the latest
// submission for that registrant (possibly a failure) as its reported status.
type projectionStatusInbox struct {
	mu       sync.Mutex
	applied  []*contracts.RegisterRequest
	latest   map[string]contracts.RegistrationState
	requests []*contracts.RegisterRequest
}

func (i *projectionStatusInbox) register(_ context.Context, request *contracts.RegisterRequest) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.requests = append(i.requests, request)
	for _, previous := range i.applied {
		if proto.Equal(previous, request) {
			return nil
		}
	}
	if !request.FullSet {
		i.latest[request.Registrant] = contracts.RegistrationState_Failed
		return nil
	}
	i.applied = append(i.applied, request)
	i.latest[request.Registrant] = contracts.RegistrationState_Applied
	return nil
}

func (i *projectionStatusInbox) status(_ context.Context, request *contracts.GetRegistrationStatusRequest) (*contracts.RegistrationStatus, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	return &contracts.RegistrationStatus{State: i.latest[request.Registrant]}, nil
}

func runtimeProjectionStatusStore(t *testing.T, inbox *projectionStatusInbox) (context.Context, *EventStore) {
	t.Helper()
	registry, model := projectionRegistry(t)
	if err := registry.AddProjection(projections.ModelBound(model)); err != nil {
		t.Fatal(err)
	}
	kernel := runtimeKernel()
	kernel.projections = &projectionKernel{register: inbox.register, status: inbox.status}
	client, ctx := supervisionClient(t, kernel, WithRegistry(registry), singleRegistrationAttempt())
	store, err := client.EventStore(ctx, "store")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	return ctx, store
}

func TestRuntimeProjectionFailedStatusRetainsDeltaForReconciliation(t *testing.T) {
	inbox := &projectionStatusInbox{latest: make(map[string]contracts.RegistrationState)}
	ctx, store := runtimeProjectionStatusStore(t, inbox)
	_, projection := runtimeModel(t)
	result, err := store.RegisterProjection(ctx, projection)
	var refusal *ProjectionRegistrationNotAppliedError
	if !result.Published || !errors.As(err, &refusal) || len(store.Projections()) != 2 {
		t.Fatalf("failed delta did not retain its desired state: %+v, %v", result, err)
	}
	requireReducerWait(t, ctx, store)
	if err := result.Wait(ctx); err != nil {
		t.Fatalf("receipt after successful reconciliation: %v", err)
	}
	requireRuntimeAppend(t, ctx, store, ProjectionOpened{})
	inbox.mu.Lock()
	defer inbox.mu.Unlock()
	if len(inbox.requests) != 3 {
		t.Fatalf("projection submissions = %d, want baseline, delta, recovery", len(inbox.requests))
	}
	baseline, delta, retry := inbox.requests[0], inbox.requests[1], inbox.requests[2]
	if baseline.Registrant == "" || delta.Registrant == "" || delta.Registrant == baseline.Registrant ||
		retry.Registrant == baseline.Registrant || retry.Registrant == delta.Registrant || !retry.FullSet || len(retry.Projections) != 2 {
		t.Fatal("projection registrations did not correlate to their submissions")
	}
}

func TestRuntimeProjectionStatusCorrelatesToSubmission(t *testing.T) {
	inbox := &projectionStatusInbox{latest: make(map[string]contracts.RegistrationState)}
	runtimeProjectionStatusStore(t, inbox)
	inbox.mu.Lock()
	inbox.latest[""] = contracts.RegistrationState_Failed
	inbox.mu.Unlock()
	// The new client resends the same acknowledged baseline. The inbox
	// deduplicates it, so polling anonymous status would report the foreign failure.
	ctx, second := runtimeProjectionStatusStore(t, inbox)
	requireRuntimeAppend(t, ctx, second, ProjectionOpened{})
}

func TestRuntimeProjectionPartialBatchKeepsPendingAdditions(t *testing.T) {
	registry, baseline := projectionRegistry(t)
	if err := registry.AddProjection(projections.ModelBound(baseline)); err != nil {
		t.Fatal(err)
	}
	first, _ := runtimeModel(t)
	second, err := readmodels.Define[RuntimeOtherModel]()
	if err != nil {
		t.Fatal(err)
	}
	a := projections.ModelBound(first, projections.WithIdentifier("first-projection"))
	b := projections.ModelBound(second, projections.WithIdentifier("second-projection"))
	var mu sync.Mutex
	applied := map[string]bool{}
	latest := map[string]contracts.RegistrationState{}
	allowSecond := false
	kernel := runtimeKernel()
	kernel.projections = &projectionKernel{
		register: func(_ context.Context, request *contracts.RegisterRequest) error {
			mu.Lock()
			defer mu.Unlock()
			latest[request.Registrant] = contracts.RegistrationState_Pending
			if !request.FullSet {
				// Lose the first delta's status, so A remains pending when B is added.
				return nil
			}
			latest[request.Registrant] = contracts.RegistrationState_Applied
			for _, definition := range request.Projections {
				id := definition.GetIdentifier()
				if id == b.Identifier() && !allowSecond {
					latest[request.Registrant] = contracts.RegistrationState_Failed
					continue
				}
				applied[id] = true
			}
			return nil
		},
		status: func(_ context.Context, request *contracts.GetRegistrationStatusRequest) (*contracts.RegistrationStatus, error) {
			mu.Lock()
			defer mu.Unlock()
			state := latest[request.Registrant]
			if state == contracts.RegistrationState_Pending {
				return nil, status.Error(codes.Unavailable, "status unavailable")
			}
			return &contracts.RegistrationStatus{State: state}, nil
		},
	}
	_, ctx, store := runtimeReducerStore(t, registry, kernel)
	firstResult, err := store.RegisterProjection(ctx, a)
	if !firstResult.Published || status.Code(err) != codes.Unavailable {
		t.Fatalf("first delta = %+v, %v; want retained addition with unavailable status", firstResult, err)
	}
	secondResult, err := store.RegisterProjection(ctx, b)
	mu.Lock()
	appliedFirst, appliedSecond := applied[a.Identifier()], applied[b.Identifier()]
	mu.Unlock()
	if !appliedFirst || appliedSecond {
		t.Fatalf("kernel applied first=%t, second=%t; want partial application", appliedFirst, appliedSecond)
	}

	var unconfirmed *ProjectionRegistrationNotAppliedError
	if !secondResult.Published || !errors.As(err, &unconfirmed) {
		t.Errorf("second result = %+v, %v; want retained addition and failed batch status", secondResult, err)
	}
	for _, declaration := range []projections.Declaration{a, b} {
		if !slices.ContainsFunc(store.Projections(), func(d projections.Definition) bool { return d.Identifier() == declaration.Identifier() }) {
			t.Errorf("desired state lost projection %q after partial application", declaration.Identifier())
		}
	}
	for _, receipt := range []ProjectionRegistration{firstResult, secondResult} {
		if err := receipt.Wait(ctx); !errors.As(err, &unconfirmed) {
			t.Errorf("receipt did not expose the unconfirmed batch outcome: %v", err)
		}
	}
	if t.Failed() {
		return
	}

	mu.Lock()
	allowSecond = true
	mu.Unlock()
	requireReducerWait(t, ctx, store)
	for _, receipt := range []ProjectionRegistration{firstResult, secondResult} {
		if err := receipt.Wait(ctx); err != nil {
			t.Errorf("receipt after successful reconciliation: %v", err)
		}
	}
}
