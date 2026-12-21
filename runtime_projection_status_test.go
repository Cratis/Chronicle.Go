// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"
	"sync"
	"testing"

	contracts "github.com/cratis/chronicle.go/contracts/projections"
	"github.com/cratis/chronicle.go/projections"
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

func TestRuntimeProjectionRefusalThenDeduplicatedBaselineUnblocksAppends(t *testing.T) {
	inbox := &projectionStatusInbox{latest: make(map[string]contracts.RegistrationState)}
	ctx, store := runtimeProjectionStatusStore(t, inbox)
	_, projection := runtimeModel(t)
	result, err := store.RegisterProjection(ctx, projection)
	var refusal *ProjectionRegistrationNotAppliedError
	if result.Published || !errors.As(err, &refusal) || len(store.Projections()) != 1 {
		t.Fatalf("runtime refusal = %+v, %v", result, err)
	}
	requireReducerWait(t, ctx, store)
	requireRuntimeAppend(t, ctx, store, ProjectionOpened{})
	inbox.mu.Lock()
	defer inbox.mu.Unlock()
	if len(inbox.requests) != 3 {
		t.Fatalf("projection submissions = %d, want baseline, delta, recovery", len(inbox.requests))
	}
	baseline, delta, retry := inbox.requests[0], inbox.requests[1], inbox.requests[2]
	if baseline.Registrant == "" || delta.Registrant == "" || delta.Registrant == baseline.Registrant || !proto.Equal(baseline, retry) {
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
