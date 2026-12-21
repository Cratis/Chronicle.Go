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
	refused  string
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
	if slices.ContainsFunc(request.Projections, func(d *contracts.ProjectionDefinition) bool { return d.GetIdentifier() == i.refused }) {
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

func TestRuntimeProjectionFailedStatusDoesNotBlockAppends(t *testing.T) {
	_, projection := runtimeModel(t)
	inbox := &projectionStatusInbox{latest: make(map[string]contracts.RegistrationState), refused: projection.Identifier()}
	ctx, store := runtimeProjectionStatusStore(t, inbox)
	result, err := store.RegisterProjection(ctx, projection)
	if !result.Published || !errors.Is(err, ErrProjectionRegistrationOutcomeUnknown) {
		t.Fatalf("failed delta = %+v, %v; want publication with unknown outcome", result, err)
	}
	// The kernel always rejects this projection, even in a cumulative request.
	requireRuntimeAppend(t, ctx, store, ProjectionOpened{})
	if err := result.Wait(ctx); !errors.Is(err, ErrProjectionRegistrationOutcomeUnknown) {
		t.Fatalf("successful append changed the original projection receipt: %v", err)
	}
	inbox.mu.Lock()
	defer inbox.mu.Unlock()
	if len(inbox.requests) != 3 {
		t.Fatalf("projection submissions = %d, want baseline, delta, recovery", len(inbox.requests))
	}
	baseline, delta, retry := inbox.requests[0], inbox.requests[1], inbox.requests[2]
	if baseline.Registrant == "" || delta.Registrant == "" || delta.Registrant == baseline.Registrant || !proto.Equal(baseline, retry) {
		t.Fatal("recovery did not replay the deduplicated baseline under its own registrant")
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

type RuntimeLaterProjectionModel struct {
	ID   string `json:"id" chronicle:"key"`
	Name string `json:"name" chronicle:"set(ProjectionOpened)"`
}

func TestRuntimeProjectionPartialBatchDoesNotPoisonLaterAddition(t *testing.T) {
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
	third, err := readmodels.Define[RuntimeLaterProjectionModel]()
	if err != nil {
		t.Fatal(err)
	}
	c := projections.ModelBound(third, projections.WithIdentifier("third-projection"))
	var mu sync.Mutex
	applied := map[string]bool{}
	latest := map[string]contracts.RegistrationState{}
	kernel := runtimeKernel()
	kernel.projections = &projectionKernel{
		register: func(_ context.Context, request *contracts.RegisterRequest) error {
			mu.Lock()
			defer mu.Unlock()
			latest[request.Registrant] = contracts.RegistrationState_Pending
			if !request.FullSet && len(request.Projections) == 1 && request.Projections[0].GetIdentifier() == a.Identifier() && !applied[a.Identifier()] {
				// Lose the first delta's status, so A remains pending when B is added.
				return nil
			}
			latest[request.Registrant] = contracts.RegistrationState_Applied
			for _, definition := range request.Projections {
				id := definition.GetIdentifier()
				if id == b.Identifier() {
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

	if !secondResult.Published || !errors.Is(err, ErrProjectionRegistrationOutcomeUnknown) {
		t.Errorf("second result = %+v, %v; want publication with unknown outcome", secondResult, err)
	}
	for _, declaration := range []projections.Declaration{a, b} {
		if slices.ContainsFunc(store.Projections(), func(d projections.Definition) bool { return d.Identifier() == declaration.Identifier() }) {
			t.Errorf("desired state still includes uncertain projection %q", declaration.Identifier())
		}
	}
	thirdResult, err := store.RegisterProjection(ctx, c)
	if err != nil || !thirdResult.Published {
		t.Errorf("later addition = %+v, %v; want successful registration", thirdResult, err)
	} else if err := thirdResult.Wait(ctx); err != nil {
		t.Errorf("later addition receipt = %v; want nil", err)
	}
	if !t.Failed() {
		resubmitted, err := store.RegisterProjection(ctx, a)
		if err != nil || !resubmitted.Published {
			t.Errorf("resubmission = %+v, %v; want successful registration", resubmitted, err)
		} else if err := resubmitted.Wait(ctx); err != nil {
			t.Errorf("resubmission receipt = %v; want nil", err)
		}
	}
	for _, receipt := range []ProjectionRegistration{firstResult, secondResult} {
		if err := receipt.Wait(ctx); !errors.Is(err, ErrProjectionRegistrationOutcomeUnknown) {
			t.Errorf("receipt did not preserve the original unknown outcome: %v", err)
		}
	}
}
