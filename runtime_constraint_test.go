// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/cratis/chronicle.go/constraints"
	constraintcontracts "github.com/cratis/chronicle.go/contracts/events/constraints"
	"github.com/cratis/chronicle.go/contracts/sequences"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func buildRuntimeConstraint(t *testing.T, builder *constraints.Builder) constraints.Definition {
	t.Helper()
	definition, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	return definition
}

func runtimeEmailConstraint(t *testing.T, name string, claimed events.Descriptor) constraints.Definition {
	t.Helper()
	return buildRuntimeConstraint(t, constraints.UniqueValues(name).On(claimed, "email"))
}

func runtimeConstraintStore(t *testing.T, kernel *supervisedKernel) (*Client, context.Context, *EventStore, events.Descriptor) {
	t.Helper()
	registry := NewRegistry()
	claimed := constraintEvent[EmailReserved](t, registry, "EmailReserved")
	addConstraint(t, registry, constraints.UniqueValues("startup").On(claimed, "tenant"))
	client, ctx, store := runtimeReducerStore(t, registry, kernel)
	if err := client.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	return client, ctx, store, claimed
}

func runtimeConstraintNames(definitions []constraints.Definition) []string {
	names := make([]string, 0, len(definitions))
	for _, definition := range definitions {
		names = append(names, definition.Name())
	}
	return names
}

func recordConstraintRequests(kernel *supervisedKernel) <-chan *constraintcontracts.RegisterConstraintsRequest {
	requests := make(chan *constraintcontracts.RegisterConstraintsRequest, 8)
	kernel.registerConstraints = func(ctx context.Context, request *constraintcontracts.RegisterConstraintsRequest) error {
		select {
		case requests <- request:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return requests
}

func requireConstraintRequest(t *testing.T, ctx context.Context, requests <-chan *constraintcontracts.RegisterConstraintsRequest, want ...string) {
	t.Helper()
	request := receiveOpening(t, ctx, requests)
	var got []string
	for _, constraint := range request.Constraints {
		got = append(got, constraint.Name)
	}
	if request.EventStore != "store" || !slices.Equal(got, want) {
		t.Fatalf("constraints request for %q = %v, want %v for store", request.EventStore, got, want)
	}
}

func requireRuntimeConstraintSuccess(t *testing.T, result ConstraintRegistration, err error) {
	t.Helper()
	if err != nil || !result.Published || !result.Outcome.IsSuccess() {
		t.Fatalf("constraint registration = %+v, %v; want published and acknowledged", result, err)
	}
}

func TestRuntimeConstraintAddedAfterConnectRegistersCumulativeSetAndReplaysOnReconnect(t *testing.T) {
	kernel := runtimeKernel()
	requests := recordConstraintRequests(kernel)
	_, ctx, store, claimed := runtimeConstraintStore(t, kernel)
	requireConstraintRequest(t, ctx, requests, "startup")
	result, err := store.RegisterConstraint(ctx, runtimeEmailConstraint(t, "runtime", claimed))
	requireRuntimeConstraintSuccess(t, result, err)
	requireConstraintRequest(t, ctx, requests, "startup", "runtime")
	if got := runtimeConstraintNames(store.Constraints()); !slices.Equal(got, []string{"startup", "runtime"}) {
		t.Fatal(got)
	}

	kernel.endStream <- status.Error(codes.Unavailable, "reconnect")
	requireConstraintRequest(t, ctx, requests, "startup", "runtime") // automatic replay, without a caller driving registration
	outcome, err := store.WaitForRegistration(ctx)
	if err != nil || !outcome.IsSuccess() || outcome.Generation <= result.Outcome.Generation || len(requests) != 0 {
		t.Fatalf("replay = %+v, %v, extra requests = %d", outcome, err, len(requests))
	}
}

func TestRuntimeConstraintSendsNoDefinitionRegistrationAndKeepsDefinitionRevision(t *testing.T) {
	kernel, _ := newRuntimeReducerKernel()
	counts := &reducerDefinitionRPCs{}
	counts.attach(kernel)
	registry := runtimeReducerRegistry(t)
	claimed := constraintEvent[EmailReserved](t, registry, "EmailReserved")
	_, ctx, store := runtimeReducerStore(t, registry, kernel)
	reduction, err := store.RegisterReducer(ctx, runtimeReduction(t, runtimeReducerModel[runtimeReducedModel](t), "added"))
	requireReducerRegistration(t, reduction, err)
	counts.assert(t, 2, true)

	before := store.definitionRoot()
	result, err := store.RegisterConstraint(ctx, runtimeEmailConstraint(t, "runtime", claimed))
	requireRuntimeConstraintSuccess(t, result, err)
	counts.assert(t, 2, true)
	current := store.definitionRoot()
	if current.definitionRevision != before.definitionRevision || current.previous != before.previous || current.reducerRevision != before.reducerRevision {
		t.Fatal("constraint changed read-model, projection or reducer-model stage revisions")
	}
	if current.revision <= before.revision {
		t.Fatal("constraint failed to advance the root revision")
	}
}

func TestRuntimeConstraintDuringQueuedProjectionDeltaSendsOneDeltaAndNoFullSet(t *testing.T) {
	kernel, _ := newRuntimeReducerKernel()
	counts, entered, release := pauseSecondModelRPC(kernel)
	requests := recordConstraintRequests(kernel)
	registry := runtimeReducerRegistry(t)
	claimed := constraintEvent[EmailReserved](t, registry, "EmailReserved")
	_, ctx, store := runtimeReducerStore(t, registry, kernel)
	_, projection := runtimeModel(t)
	projectionDone := make(chan error, 1)
	go func() { _, err := store.RegisterProjection(ctx, projection); projectionDone <- err }()
	awaitSignal(t, ctx, entered)

	cancelPublishedConstraint(t, ctx, store, runtimeEmailConstraint(t, "runtime", claimed))
	close(release)
	if err := receiveOpening(t, ctx, projectionDone); err != nil {
		t.Fatal(err)
	}
	requireReducerWait(t, ctx, store)
	counts.assert(t, 2, true, false)
	requireConstraintRequest(t, ctx, requests, "runtime")
	if len(requests) != 0 {
		t.Fatal("constraint registration sent an extra request")
	}
}

func cancelPublishedConstraint(t *testing.T, ctx context.Context, store *EventStore, definition constraints.Definition) {
	t.Helper()
	attempt, cancel := context.WithCancel(ctx)
	defer cancel()
	store.client.mu.Lock()
	changed := store.definitions.changed
	store.client.mu.Unlock()
	type registration struct {
		published bool
		err       error
	}
	done := make(chan registration, 1)
	go func() {
		result, err := store.RegisterConstraint(attempt, definition)
		done <- registration{result.Published, err}
	}()
	select {
	case <-changed:
	case result := <-done:
		t.Fatalf("constraint did not publish while projection was queued: %+v", result)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
	if result := receiveOpening(t, ctx, done); !result.published || !errors.Is(result.err, context.Canceled) {
		t.Fatalf("after cancellation = %+v; want retained publication", result)
	}
}

type runtimeDeclaredEmail struct {
	Email string `json:"email" chronicle:"unique(name=\"derived\")"`
}

func TestRuntimeConstraintRefusesConflictsWithoutPublication(t *testing.T) {
	kernel := runtimeKernel()
	requests := recordConstraintRequests(kernel)
	registry := NewRegistry()
	claimed := constraintEvent[EmailReserved](t, registry, "EmailReserved")
	constraintEvent[runtimeDeclaredEmail](t, registry, "DeclaredEmail")
	binary := constraintEvent[runtimeBinaryPayload](t, registry, "BinaryPayload")
	addConstraint(t, registry, constraints.UniqueValues("startup").On(claimed, "tenant"))
	_, ctx, store := runtimeReducerStore(t, registry, kernel)
	added := runtimeEmailConstraint(t, "runtime", claimed)
	result, err := store.RegisterConstraint(ctx, added)
	requireRuntimeConstraintSuccess(t, result, err)

	foreign := NewRegistry()
	unknown := constraintEvent[EmailReleased](t, foreign, "unknown")
	wrongType := constraintEvent[runtimeDeclaredEmail](t, foreign, "EmailReserved")
	wrongSchema := runtimeConstraintForeignSchema(t, claimed.Ref().ID)
	uniqueType := func(event events.Descriptor) constraints.Definition {
		return buildRuntimeConstraint(t, constraints.UniqueEventTypes(event).WithName("new"))
	}
	cases := []struct {
		name string
		def  constraints.Definition
	}{
		{"duplicate startup name", runtimeEmailConstraint(t, "startup", claimed)},
		{"duplicate derived name", runtimeEmailConstraint(t, "derived", claimed)},
		{"duplicate runtime name", added},
		{"foreign participating event", uniqueType(unknown)},
		{"foreign removal event", buildRuntimeConstraint(t, constraints.UniqueEventTypes(claimed).WithName("new").RemovedWith(unknown))},
		{"foreign field event type", runtimeEmailConstraint(t, "new", wrongType)},
		{"foreign field event schema", runtimeEmailConstraint(t, "new", wrongSchema)},
		{"zero definition", constraints.Definition{}},
	}
	rpcs := len(requests)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			requireRuntimeConstraintRefusal(t, ctx, store, tc.def, ErrInvalidConfiguration)
		})
	}
	t.Run("nil context", func(t *testing.T) {
		var none context.Context
		requireRuntimeConstraintRefusal(t, none, store, uniqueType(claimed), ErrInvalidConfiguration)
	})
	t.Run("nil store", func(t *testing.T) {
		requireRuntimeConstraintRefusal(t, ctx, nil, uniqueType(claimed), ErrInvalidConfiguration)
	})
	t.Run("binary unique property cannot be built", func(t *testing.T) {
		if _, err := constraints.UniqueValues("binary").On(binary, "Payload").Build(); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("binary unique property = %v; want ErrUnsupported", err)
		}
	})
	if len(requests) != rpcs {
		t.Fatal("refused additions sent constraint RPCs")
	}
}

func runtimeConstraintForeignSchema(t *testing.T, id events.TypeID) events.Descriptor {
	t.Helper()
	released, err := events.Define[EmailReleased]()
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := events.Define[EmailReserved](events.WithID(id), events.WithCompensationFor(released))
	if err != nil {
		t.Fatal(err)
	}
	return foreign.Descriptor()
}

func requireRuntimeConstraintRefusal(t *testing.T, ctx context.Context, store *EventStore, def constraints.Definition, want error) {
	t.Helper()
	var before *definitionRoot
	if store != nil {
		before = store.definitionRoot()
	}
	result, err := store.RegisterConstraint(ctx, def)
	if result.Published || !errors.Is(err, want) {
		t.Fatalf("constraint registration = %+v, %v; want unpublished with %v", result, err, want)
	}
	if store != nil && store.definitionRoot() != before {
		t.Fatal("refused registration changed the root")
	}
}

func TestRuntimeConstraintSharedAcrossCachedNamespacesInOneGeneration(t *testing.T) {
	kernel := runtimeKernel()
	requests := recordConstraintRequests(kernel)
	client, ctx, one, claimed := runtimeConstraintStore(t, kernel)
	two, err := client.EventStore(ctx, "store", WithNamespace("two"))
	if err != nil {
		t.Fatal(err)
	}
	requireConstraintRequest(t, ctx, requests, "startup")
	added, err := one.RegisterConstraint(ctx, runtimeEmailConstraint(t, "runtime", claimed))
	requireRuntimeConstraintSuccess(t, added, err)
	requireConstraintRequest(t, ctx, requests, "startup", "runtime")
	reused, err := two.WaitForRegistration(ctx)
	if err != nil || !reused.IsSuccess() || reused.Generation != added.Outcome.Generation || len(requests) != 0 {
		t.Fatalf("second namespace = %+v, %v, extra requests = %d", reused, err, len(requests))
	}
	if got := runtimeConstraintNames(two.Constraints()); !slices.Equal(got, []string{"startup", "runtime"}) {
		t.Fatal(got)
	}
}

func TestRuntimeConstraintPublishedFailureRetainsAndWaitForRegistrationRetries(t *testing.T) {
	kernel := runtimeKernel()
	requests := recordConstraintRequests(kernel)
	record := kernel.registerConstraints
	var calls atomic.Int32
	kernel.registerConstraints = func(ctx context.Context, req *constraintcontracts.RegisterConstraintsRequest) error {
		if err := record(ctx, req); err != nil {
			return err
		}
		if calls.Add(1) == 2 {
			return status.Error(codes.Unavailable, "try again")
		}
		return nil
	}
	_, ctx, store, claimed := runtimeConstraintStore(t, kernel)
	requireConstraintRequest(t, ctx, requests, "startup")
	definition := runtimeEmailConstraint(t, "runtime", claimed)
	result, err := store.RegisterConstraint(ctx, definition)
	failed := slices.ContainsFunc(result.Outcome.Artifacts, func(a ArtifactRegistration) bool {
		return a.Name == "constraints" && status.Code(a.Failure) == codes.Unavailable
	})
	if !result.Published || err == nil || !failed {
		t.Fatalf("after rejection = %+v, %v; want published with constraints failure", result, err)
	}
	requireConstraintRequest(t, ctx, requests, "startup", "runtime")
	requireRuntimeConstraintRefusal(t, ctx, store, definition, ErrInvalidConfiguration)
	requireReducerWait(t, ctx, store)
	requireConstraintRequest(t, ctx, requests, "startup", "runtime")
	if len(requests) != 0 {
		t.Fatal("constraint registration sent an extra request")
	}
}

func TestRuntimeConstraintCancellationBeforePublicationChangesNothing(t *testing.T) {
	kernel := runtimeKernel()
	requests := recordConstraintRequests(kernel)
	_, ctx, store, claimed := runtimeConstraintStore(t, kernel)
	requireConstraintRequest(t, ctx, requests, "startup")
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	requireRuntimeConstraintRefusal(t, canceled, store, runtimeEmailConstraint(t, "runtime", claimed), context.Canceled)
	if len(requests) != 0 {
		t.Fatal("cancelled addition sent a constraint RPC")
	}
}

func TestRuntimeConstraintConcurrentAddsPublishOncePerName(t *testing.T) {
	_, ctx, store, claimed := runtimeConstraintStore(t, runtimeKernel())
	names := []string{"one", "two", "three", "one"}
	type registration struct {
		name   string
		result ConstraintRegistration
		err    error
	}
	start := make(chan struct{})
	done := make(chan registration, len(names))
	for _, name := range names {
		definition := runtimeEmailConstraint(t, name, claimed)
		go func() {
			<-start
			result, err := store.RegisterConstraint(ctx, definition)
			done <- registration{name, result, err}
		}()
	}
	close(start)
	var published []string
	for range names {
		got := receiveOpening(t, ctx, done)
		if got.name == "one" && !got.result.Published && errors.Is(got.err, ErrInvalidConfiguration) {
			continue
		}
		requireRuntimeConstraintSuccess(t, got.result, got.err)
		published = append(published, got.name)
	}
	slices.Sort(published)
	definitions := runtimeConstraintNames(store.Constraints())
	slices.Sort(definitions)
	if !slices.Equal(published, []string{"one", "three", "two"}) || !slices.Equal(definitions, []string{"one", "startup", "three", "two"}) {
		t.Fatalf("published = %v, store constraints = %v", published, definitions)
	}
}

func TestRuntimeConstraintViolationMessageResolves(t *testing.T) {
	kernel := runtimeKernel()
	kernel.appendMany = func(request *sequences.AppendManyRequest) *sequences.CommandResult_AppendManyResponse {
		violation := &sequences.ConstraintViolation{
			EventTypeId: "EmailReserved", ConstraintName: "runtime", ConstraintType: sequences.ConstraintType_Unique,
			Message: "kernel message", Details: map[string]string{constraints.PropertyValue: "address"},
		}
		return &sequences.CommandResult_AppendManyResponse{
			IsAuthorized: true, Response: &sequences.AppendManyResponse{
				CorrelationId: request.CorrelationId, HasConstraintViolations: true, ConstraintViolations: []*sequences.ConstraintViolation{violation},
			},
		}
	}
	_, ctx, store, claimed := runtimeConstraintStore(t, kernel)
	definition := buildRuntimeConstraint(t, constraints.UniqueValues("runtime").On(claimed, "email").WithMessage("{PropertyValue} already claimed"))
	result, err := store.RegisterConstraint(ctx, definition)
	requireRuntimeConstraintSuccess(t, result, err)
	batch, err := store.EventLog().AppendMany(ctx, "source", []any{EmailReserved{Email: "address"}},
		eventsequences.WithScope(eventsequences.Scope{Expectation: eventsequences.NoCheck()}))
	if err != nil || batch.Disposition != eventsequences.Rejected || len(batch.ConstraintViolations) != 1 {
		t.Fatalf("append result = %+v, %v; want constraint rejection", batch, err)
	}
	if got := batch.ConstraintViolations[0].Message; got != "address already claimed" {
		t.Fatalf("runtime violation message = %q", got)
	}
}

func TestRuntimeConstraintPermanentRefusalRollsBackAndAppendsProceed(t *testing.T) {
	kernel := runtimeKernel()
	requests := recordConstraintRequests(kernel)
	record := kernel.registerConstraints
	var calls atomic.Int32
	kernel.registerConstraints = func(ctx context.Context, req *constraintcontracts.RegisterConstraintsRequest) error {
		if err := record(ctx, req); err != nil {
			return err
		}
		if calls.Add(1) == 2 {
			return status.Error(codes.InvalidArgument, "refused")
		}
		return nil
	}
	_, ctx, store, claimed := runtimeConstraintStore(t, kernel)
	requireConstraintRequest(t, ctx, requests, "startup")
	before := store.definitionRoot().revision
	definition := runtimeEmailConstraint(t, "runtime", claimed)
	result, err := store.RegisterConstraint(ctx, definition)
	requirePermanentRuntimeRefusal(t, result.Published, result.Outcome, err, "constraints", codes.InvalidArgument)
	root := store.definitionRoot()
	if root.revision <= before+1 || !slices.Equal(runtimeConstraintNames(root.snapshot.constraints), []string{"startup"}) {
		t.Errorf("refused constraint retained at revision %d", root.revision)
	}
	requireRuntimeAppend(t, ctx, store, EmailReserved{})
	requireReducerWait(t, ctx, store)
	requireConstraintRequest(t, ctx, requests, "startup", "runtime")
	requireConstraintRequest(t, ctx, requests, "startup")
	result, err = store.RegisterConstraint(ctx, definition)
	requireRuntimeConstraintSuccess(t, result, err)
}
