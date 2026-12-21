// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	contracts "github.com/cratis/chronicle.go/contracts/observation/reactors"
	projectioncontracts "github.com/cratis/chronicle.go/contracts/projections"
	modelcontracts "github.com/cratis/chronicle.go/contracts/readmodels"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/graphs"
	"github.com/cratis/chronicle.go/internal/decision"
	"github.com/cratis/chronicle.go/reactors"
	"google.golang.org/grpc"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func runtimeReactor(t *testing.T, id reactors.ID, options ...reactors.Option) reactors.Declaration {
	t.Helper()
	declaration, err := reactors.DefineHandler(id, func(context.Context, ProjectionOpened) error { return nil }, options...)
	if err != nil {
		t.Fatal(err)
	}
	return declaration
}

func runtimeReactorClient(t *testing.T, options ...ClientOption) (*Client, context.Context, *EventStore, *openingReactorServer, *supervisedKernel) {
	t.Helper()
	registry, _ := projectionRegistry(t)
	if err := RegisterReactorHandler(registry, "startup", func(context.Context, ProjectionOpened) error { return nil }); err != nil {
		t.Fatal(err)
	}
	server := &openingReactorServer{registered: make(chan *contracts.RegisterReactor, 16)}
	kernel := runtimeKernel()
	kernel.reactors = server
	client, ctx := supervisionClient(t, kernel, append(options, WithRegistry(registry))...)
	store, err := client.EventStore(ctx, "store")
	if err != nil {
		t.Fatal(err)
	}
	if first := receiveOpening(t, ctx, server.registered); first.Reactor.ReactorId != "startup" {
		t.Fatal("startup reactor not opened", first.Reactor.ReactorId)
	}
	return client, ctx, store, server, kernel
}

func TestRuntimeReactorAddedAfterConnectOpensAndSurvivesReconnect(t *testing.T) {
	_, ctx, store, server, kernel := runtimeReactorClient(t)
	result, err := store.RegisterReactor(ctx, runtimeReactor(t, "added"))
	if err != nil || !result.Published || !result.Outcome.IsSuccess() {
		t.Fatal(result, err)
	}
	if err := result.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if got := receiveOpening(t, ctx, server.registered); got.Reactor.ReactorId != "added" {
		t.Fatal("added reactor not opened", got.Reactor.ReactorId)
	}
	kernel.endStream <- status.Error(codes.Unavailable, "restart")
	seen := map[string]bool{}
	for len(seen) < 2 {
		seen[receiveOpening(t, ctx, server.registered).Reactor.ReactorId] = true
	}
	if !seen["startup"] || !seen["added"] {
		t.Fatal("reconnect replay lost a reactor", seen)
	}
}

func TestRuntimeReactorRefusesConflictsAndUnsupportedSourcesWithoutPublication(t *testing.T) {
	for name, tc := range map[string]struct {
		declaration reactors.Declaration
		want        error
	}{
		"duplicate startup identity": {runtimeReactor(t, "startup"), ErrInvalidConfiguration},
		"inbox sequence":             {runtimeReactor(t, "inbox", reactors.WithEventSequence("inbox-origin")), ErrUnsupported},
		"cross store source":         {runtimeReactor(t, "cross", reactors.WithSourceStore("elsewhere")), ErrUnsupported},
	} {
		t.Run(name, func(t *testing.T) {
			_, ctx, store, _, _ := runtimeReactorClient(t)
			before := store.definitionRoot()
			result, err := store.RegisterReactor(ctx, tc.declaration)
			if !errors.Is(err, tc.want) || result.Published || store.definitionRoot() != before {
				t.Fatal(result, err)
			}
		})
	}
}

func TestRuntimeReactorPublicationStalesGuardsAndKeepsReadModelStages(t *testing.T) {
	client, ctx, store, _, _ := runtimeReactorClient(t)
	_, model := projectionRegistry(t)
	catalog := store.definitionRoot().decisions
	token := decision.Issue(decision.Evidence{Target: decision.Target{Client: client, Store: string(store.name), Namespace: string(store.namespace), Sequence: string(events.EventLog)}, Model: string(model.Identifier()), Key: "key", Types: []events.TypeRef{{ID: "ProjectionOpened", Generation: 1}}, Catalog: catalog, Epoch: catalog.ExpectedEpoch, Generation: 1, Check: func() error { return nil }})
	if _, err := store.RegisterReactor(ctx, runtimeReactor(t, "added")); err != nil {
		t.Fatal(err)
	}
	target := (&clientTransport{client: client, store: store}).DecisionTarget(events.EventLog)
	if err := decision.Enroll(token, target, store, func(*decision.Guard) error { return nil }); !errors.Is(err, decision.ErrStale) {
		t.Fatal("guard issued before the addition stayed valid", err)
	}
	root := store.definitionRoot()
	if root.revision != 2 || root.definitionRevision != 1 || len(root.snapshot.reactors) != 2 {
		t.Fatal("root revisions", root.revision, root.definitionRevision)
	}
}

func TestRuntimeReactorConcurrentAddsAllPublish(t *testing.T) {
	_, ctx, store, server, _ := runtimeReactorClient(t)
	ids := []reactors.ID{"a", "b", "c", "d"}
	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if result, err := store.RegisterReactor(ctx, runtimeReactor(t, id)); err != nil || !result.Published {
				t.Error(id, result, err)
			}
		}()
	}
	wg.Wait()
	seen := map[string]bool{}
	deadline := time.After(10 * time.Second)
	for len(seen) < len(ids) {
		select {
		case got := <-server.registered:
			seen[got.Reactor.ReactorId] = true
		case <-deadline:
			t.Fatal("not every concurrent reactor opened", seen)
		}
	}
	if got := len(store.definitionRoot().snapshot.reactors); got != 5 {
		t.Fatal("lost a concurrent addition", got)
	}
}

func TestRuntimeReactorAttachesToOtherCachedNamespaceOnItsNextPass(t *testing.T) {
	client, ctx, one, server, _ := runtimeReactorClient(t)
	two, err := client.EventStore(ctx, "store", WithNamespace("two"))
	if err != nil {
		t.Fatal(err)
	}
	if got := receiveOpening(t, ctx, server.registered); got.Reactor.ReactorId != "startup" || got.Namespace != "two" {
		t.Fatal("second namespace startup", got)
	}
	if _, err := one.RegisterReactor(ctx, runtimeReactor(t, "added")); err != nil {
		t.Fatal(err)
	}
	if got := receiveOpening(t, ctx, server.registered); got.Reactor.ReactorId != "added" || got.Namespace == "two" {
		t.Fatal("addition attached to the wrong namespace first", got)
	}
	if outcome, err := two.WaitForRegistration(ctx); err != nil || !outcome.IsSuccess() {
		t.Fatal(outcome, err)
	}
	if got := receiveOpening(t, ctx, server.registered); got.Reactor.ReactorId != "added" || got.Namespace != "two" {
		t.Fatal("other namespace did not attach lazily", got)
	}
}

func TestRuntimeReactorRefusesGraphNameBeforePublication(t *testing.T) {
	registry, _ := projectionRegistry(t)
	registered, err := RegisterEvent[GxPersonRegistered](registry, events.WithID("gx-person-registered"))
	if err != nil {
		t.Fatal(err)
	}
	graph, err := gvGraph(t, "People", registered, func(*graphs.Node) []*graphs.View { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if err = registry.AddGraph(graph); err != nil {
		t.Fatal(err)
	}
	kernel := runtimeKernel()
	kernel.reactors = &openingReactorServer{registered: make(chan *contracts.RegisterReactor, 16)}
	client, ctx := supervisionClient(t, kernel, WithRegistry(registry), WithDefaultGraphSinkType(graphs.InMemoryGraph))
	store, err := client.EventStore(ctx, "store")
	if err != nil {
		t.Fatal(err)
	}
	before := store.definitionRoot()
	result, err := store.RegisterReactor(ctx, runtimeReactor(t, "People"))
	if !errors.Is(err, ErrInvalidConfiguration) || result.Published || store.definitionRoot() != before {
		t.Fatal(result, err)
	}
}

// A reactor published while a projection delta is still dispatching supersedes
// the root but not the definitions: the delta must neither fail nor escalate to
// a destructive full set.
func TestRuntimeReactorDuringQueuedProjectionDeltaSendsOneDeltaAndNoFullSet(t *testing.T) {
	registry, _ := projectionRegistry(t)
	if err := RegisterReactorHandler(registry, "startup", func(context.Context, ProjectionOpened) error { return nil }); err != nil {
		t.Fatal(err)
	}
	kernel := runtimeKernel()
	kernel.reactors = &openingReactorServer{registered: make(chan *contracts.RegisterReactor, 16)}
	entered, release := make(chan struct{}), make(chan struct{})
	var modelCalls, deltas, fulls atomic.Int32
	kernel.readModels.(*readModelKernel).register = func(ctx context.Context, _ *modelcontracts.RegisterManyRequest) error {
		if modelCalls.Add(1) == 2 {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	var projectionCalls atomic.Int32
	kernel.projections.(*projectionKernel).register = func(_ context.Context, r *projectioncontracts.RegisterRequest) error {
		if projectionCalls.Add(1) == 1 {
			return nil
		}
		if r.FullSet {
			fulls.Add(1)
		} else {
			deltas.Add(1)
		}
		return nil
	}
	client, ctx := supervisionClient(t, kernel, WithRegistry(registry), singleRegistrationAttempt())
	store, err := client.EventStore(ctx, "store")
	if err != nil {
		t.Fatal(err)
	}
	_, declaration := runtimeModel(t)
	projectionDone, reactorDone := make(chan error, 1), make(chan error, 1)
	go func() { _, err := store.RegisterProjection(ctx, declaration); projectionDone <- err }()
	awaitSignal(t, ctx, entered)
	// The reactor caller stops waiting once its root is published, so only the
	// queued projection pass drives the definitions after the release.
	reactorCtx, stopWaiting := context.WithCancel(ctx)
	defer stopWaiting()
	go func() { _, err := store.RegisterReactor(reactorCtx, runtimeReactor(t, "added")); reactorDone <- err }()
	for store.definitionRoot().revision < 3 {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	stopWaiting()
	if err := <-reactorDone; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	close(release)
	select {
	case err := <-projectionDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := store.WaitForRegistration(ctx); err != nil {
		t.Fatal(err)
	}
	if fulls.Load() != 0 || deltas.Load() != 1 {
		t.Fatalf("definition dispatches: %d delta, %d full set", deltas.Load(), fulls.Load())
	}
}

// A revision that completed a full pass must be reused by a following
// reactor-only pass even when its predecessor's acknowledgement lands late;
// consulting the predecessor first would resend both stages as a delta.
func TestRuntimeCumulativeReusesFullCurrentPassWhenPredecessorAcknowledgesLate(t *testing.T) {
	client, ctx, store, _, _ := runtimeReactorClient(t)
	g := client.current
	policy := client.config.registrationRetry
	policy.MaxAttempts = 1
	succeed := func(revision uint64, full bool) {
		for _, stage := range []string{"read-models", "projections"} {
			g.registrations.For(definitionStageKey(store.name, revision, stage, full)).Run(ctx, g.number, policy, retryRegistration, func(context.Context) ([]ArtifactRegistration, error) {
				return []ArtifactRegistration{{Name: stage}}, nil
			})
		}
	}
	root := &definitionRoot{revision: 12, definitionRevision: 11, previous: 10}
	succeed(11, true)
	succeed(10, false)
	if !store.cumulativeRegistration(g, root) {
		t.Fatal("a fully acknowledged current pass was not reused; the next pass would resend a delta")
	}
}

func TestRuntimeReactorRefusedOpeningDoesNotBlockAppends(t *testing.T) {
	registry, _ := projectionRegistry(t)
	kernel := runtimeKernel()
	kernel.streamInterceptor = func(ctx context.Context, desc *grpc.StreamDesc, conn *grpc.ClientConn, method string, streamer grpc.Streamer, options ...grpc.CallOption) (grpc.ClientStream, error) {
		if method == contracts.Reactors_Observe_FullMethodName {
			return nil, status.Error(codes.InvalidArgument, "refused")
		}
		return streamer(ctx, desc, conn, method, options...)
	}
	_, ctx, store := runtimeReducerStore(t, registry, kernel)
	result, err := store.RegisterReactor(ctx, runtimeReactor(t, "refused"))
	requirePermanentRuntimeRefusal(t, result.Published, result.Outcome, err, "reactors", codes.InvalidArgument)
	var rollback *RegistrationError
	if err := result.Wait(ctx); !errors.As(err, &rollback) || status.Code(err) != codes.InvalidArgument {
		t.Fatalf("refused reactor disposition = %v", err)
	}
	requireRuntimeAppend(t, ctx, store, ProjectionOpened{})
}

func runtimeStoreSkippingSession(t *testing.T) (*EventStore, context.Context, error) {
	t.Helper()
	registry, _ := projectionRegistry(t)
	startup := runtimeReducerRegistry(t)
	_, startupErr := NewClient(WithConnectionString("chronicle://test"), WithRegistry(startup), WithSkipKeepAlive())
	if !errors.Is(startupErr, ErrInvalidConfiguration) {
		t.Fatal(startupErr)
	}
	client, ctx := supervisionClient(t, runtimeKernel(), WithRegistry(registry), WithSkipKeepAlive(), singleRegistrationAttempt())
	client.config.borrowed = readinessProbeConn{client.config.borrowed}
	store, err := client.EventStore(ctx, "store")
	if err != nil {
		t.Fatal(err)
	}
	return store, ctx, startupErr
}

func requireSkipKeepAliveRefusal(t *testing.T, err, startup error, published bool, before uint64, store *EventStore) {
	t.Helper()
	if published || !errors.Is(err, ErrInvalidConfiguration) || err.Error() != startup.Error() || store.definitionRoot().revision != before {
		t.Fatalf("published=%v, err=%v, revision=%d; want startup refusal and unchanged revision %d", published, err, store.definitionRoot().revision, before)
	}
}

func TestRuntimeReactorRefusedWithSkipKeepAliveBeforePublication(t *testing.T) {
	store, ctx, startup := runtimeStoreSkippingSession(t)
	before := store.definitionRoot().revision
	result, err := store.RegisterReactor(ctx, runtimeReactor(t, "added"))
	requireSkipKeepAliveRefusal(t, err, startup, result.Published, before, store)
}

func TestRuntimeReactorAuthorizationCanCloseOnCallerContext(t *testing.T) {
	registry, _ := projectionRegistry(t)
	var client *Client
	type closeKey struct{}
	source := decisionTokenSource(func(ctx context.Context) (Token, error) {
		if ctx.Value(closeKey{}) != nil {
			if err := client.Close(); err != nil {
				return Token{}, err
			}
		}
		return Token{AccessToken: "valid"}, nil
	})
	var ctx context.Context
	client, ctx = supervisionClient(t, runtimeKernel(), WithRegistry(registry), WithTokenSource(source))
	store, err := client.EventStore(ctx, "store")
	if err != nil {
		t.Fatal(err)
	}
	type completion struct {
		published bool
		err       error
	}
	done := make(chan completion, 1)
	declaration := runtimeReactor(t, "close-in-auth")
	go func() {
		result, err := store.RegisterReactor(context.WithValue(ctx, closeKey{}, true), declaration)
		done <- completion{result.Published, err}
	}()
	if result := receiveOpening(t, ctx, done); !result.published || result.err == nil {
		t.Fatal(result)
	}
}
