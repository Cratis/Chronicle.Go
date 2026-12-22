// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"
	"maps"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cratis/chronicle.go/branches"
	"github.com/cratis/chronicle.go/constraints"
	clients "github.com/cratis/chronicle.go/contracts/clients"
	constraintcontracts "github.com/cratis/chronicle.go/contracts/events/constraints"
	"github.com/cratis/chronicle.go/contracts/eventstores"
	"github.com/cratis/chronicle.go/contracts/eventtypes"
	"github.com/cratis/chronicle.go/contracts/namespaces"
	subscriptioncontracts "github.com/cratis/chronicle.go/contracts/observation/eventstoresubscriptions"
	reactorcontracts "github.com/cratis/chronicle.go/contracts/observation/reactors"
	reducercontracts "github.com/cratis/chronicle.go/contracts/observation/reducers"
	projectioncontracts "github.com/cratis/chronicle.go/contracts/projections"
	modelcontracts "github.com/cratis/chronicle.go/contracts/readmodels"
	seedcontracts "github.com/cratis/chronicle.go/contracts/seeding"
	"github.com/cratis/chronicle.go/contracts/sequences"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/reactors"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/cratis/chronicle.go/reducers"
	"github.com/cratis/chronicle.go/seeding"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

var restrictedModes = []struct {
	name    string
	mode    RegistrationMode
	catalog map[string]int
}{
	{"event types only", RegistrationEventTypesOnly, map[string]int{
		eventstores.EventStores_EnsureEventStore_FullMethodName: 1,
		namespaces.Namespaces_EnsureNamespace_FullMethodName:    1,
		eventtypes.EventTypes_RegisterEventTypes_FullMethodName: 1,
	}},
	{"at deployment", RegistrationAtDeployment, map[string]int{}},
}

// sentRegistrations records every RPC the fake kernel receives, apart from the
// connection service and appends, so "nothing else is sent" is exhaustive.
type sentRegistrations struct {
	mu     sync.Mutex
	counts map[string]int
}

func (r *sentRegistrations) record(method string) {
	if strings.Contains(method, "ConnectionService") || method == sequences.EventSequences_Append_FullMethodName {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counts[method]++
}

func (r *sentRegistrations) snapshot() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return maps.Clone(r.counts)
}

// everyArtifactRegistry holds one artifact of each kind a handle can register.
func everyArtifactRegistry(t *testing.T) *Registry {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	r := seedRegistry(t, func(b *seeding.Builder) error { seeding.For(b, "one", lifecycleEvent{Name: "seed"}); return nil })
	_, err := RegisterEvent[OriginFirst](r, events.WithID("first"), events.WithSourceStore("origin"))
	must(err)
	event, err := events.Define[lifecycleEvent]()
	must(err)
	constraint, err := constraints.UniqueEventTypes(event.Descriptor()).Build()
	must(err)
	must(r.AddConstraint(constraint))
	projected, err := RegisterReadModel[seededProjection](r)
	must(err)
	must(r.AddProjection(projections.ModelBound(projected, projections.FromEvent(event))))
	folded, err := RegisterReadModel[seededFold](r)
	must(err)
	must(RegisterReducerHandlers(r, folded, "mode-reducer", []reducers.Handler{reducers.On(func(_ context.Context, e lifecycleEvent, _ *seededFold, _ events.Context) (*seededFold, error) {
		return &seededFold{Name: e.Name}, nil
	})}))
	must(RegisterReactorHandler(r, "mode-reactor", func(context.Context, lifecycleEvent) error { return nil }))
	return r
}

func modeClient(t *testing.T, k *supervisedKernel, options ...ClientOption) (*Client, context.Context, *sentRegistrations) {
	t.Helper()
	sent := &sentRegistrations{counts: map[string]int{}}
	k.endStream = make(chan error, 1)
	k.registered = make(chan struct{}, 100)
	k.namespaceCounts = map[string]int{}
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer(grpc.WaitForHandlers(true),
		grpc.UnaryInterceptor(func(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			sent.record(info.FullMethod)
			return handler(ctx, request)
		}),
		grpc.StreamInterceptor(func(service any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			sent.record(info.FullMethod)
			return handler(service, stream)
		}))
	var called atomic.Bool
	clients.RegisterConnectionServiceServer(server, k)
	eventstores.RegisterEventStoresServer(server, k)
	eventtypes.RegisterEventTypesServer(server, k)
	namespaces.RegisterNamespacesServer(server, k)
	constraintcontracts.RegisterConstraintsServer(server, k)
	sequences.RegisterEventSequencesServer(server, k)
	modelcontracts.RegisterReadModelsServer(server, &seedModels{called: &called})
	projectioncontracts.RegisterProjectionsServer(server, &seedProjections{called: &called})
	reactorcontracts.RegisterReactorsServer(server, &seedReactors{})
	reducercontracts.RegisterReducersServer(server, &seedReducers{})
	seedcontracts.RegisterEventSeedingServer(server, &seedKernel{})
	subscriptioncontracts.RegisterEventStoreSubscriptionsServer(server, &automaticSubscriptionKernel{})
	served := make(chan struct{})
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
		<-served
	})
	go serveSupervisionFixture(server, listener, served, t.Error)
	conn, err := grpc.NewClient("passthrough:///registration-mode", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	base := []ClientOption{WithGRPCConnection(conn), WithConnectionString("chronicle://test"), WithRegistry(everyArtifactRegistry(t)), WithNoAuthentication(), seedPolicy()}
	client, err := NewClient(append(base, options...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	return client, ctx, sent
}

func openMode(t *testing.T, ctx context.Context, client *Client, name StoreName, options ...StoreOption) *EventStore {
	t.Helper()
	store, err := client.EventStore(ctx, name, options...)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func appendMode(t *testing.T, ctx context.Context, store *EventStore) {
	t.Helper()
	if _, err := store.EventLog().Append(ctx, "source", lifecycleEvent{Name: "appended"}, eventsequences.WithScope(eventsequences.Scope{Expectation: eventsequences.NoCheck()})); err != nil {
		t.Fatal(err)
	}
}

func assertSent(t *testing.T, sent *sentRegistrations, want map[string]int) {
	t.Helper()
	if got := sent.snapshot(); !maps.Equal(got, want) {
		t.Fatalf("sent %v, want %v", got, want)
	}
}

func assertInlineRegistration(t *testing.T, sent *sentRegistrations) {
	t.Helper()
	got := sent.snapshot()
	for _, method := range []string{
		projectioncontracts.Projections_Register_FullMethodName,
		reactorcontracts.Reactors_Observe_FullMethodName,
		reducercontracts.Reducers_Observe_FullMethodName,
		seedcontracts.EventSeeding_SeedEvents_FullMethodName,
	} {
		if got[method] != 1 {
			t.Fatalf("%s sent %d times: %v", method, got[method], got)
		}
	}
}

func TestRegistrationModeEventTypesOnlyRegistersOnlyTheCatalog(t *testing.T) {
	kernel := &supervisedKernel{}
	client, ctx, sent := modeClient(t, kernel, WithRegistrationMode(RegistrationEventTypesOnly))
	store := openMode(t, ctx, client, "store")
	appendMode(t, ctx, store)
	assertSent(t, sent, restrictedModes[0].catalog)
	if kernel.appends.Load() != 1 || store.RegistrationMode() != RegistrationEventTypesOnly {
		t.Fatal(kernel.appends.Load(), store.RegistrationMode())
	}
}

func TestRegistrationModeAtDeploymentSendsNoRegistration(t *testing.T) {
	kernel := &supervisedKernel{}
	client, ctx, sent := modeClient(t, kernel, WithRegistrationMode(RegistrationAtDeployment))
	store := openMode(t, ctx, client, "store")
	outcome, err := store.WaitForRegistration(ctx)
	if err != nil || !outcome.HasRun || outcome.Failure != nil || len(outcome.Artifacts) != 0 {
		t.Fatal(outcome, err)
	}
	appendMode(t, ctx, store)
	assertSent(t, sent, map[string]int{})
	if kernel.appends.Load() != 1 {
		t.Fatal(kernel.appends.Load())
	}
}

func TestRegistrationModeSurvivesReconnect(t *testing.T) {
	for _, tc := range restrictedModes {
		t.Run(tc.name, func(t *testing.T) {
			kernel := &supervisedKernel{}
			client, ctx, sent := modeClient(t, kernel, WithRegistrationMode(tc.mode))
			store := openMode(t, ctx, client, "store")
			assertSent(t, sent, tc.catalog)
			client.mu.Lock()
			old := client.current
			client.mu.Unlock()
			kernel.endStream <- status.Error(codes.Unavailable, "restart")
			awaitSignal(t, ctx, old.ctx.Done())
			if err := client.Ready(ctx); err != nil {
				t.Fatal(err)
			}
			appendMode(t, ctx, store)
			twice := maps.Clone(tc.catalog)
			for method := range twice {
				twice[method] = 2
			}
			assertSent(t, sent, twice)
		})
	}
}

func TestRegistrationModeDoesNotReplayUnsentArtifacts(t *testing.T) {
	for _, tc := range restrictedModes {
		t.Run(tc.name, func(t *testing.T) {
			client, ctx, _ := modeClient(t, &supervisedKernel{}, WithRegistrationMode(tc.mode))
			store := openMode(t, ctx, client, "store")
			client.mu.Lock()
			g := client.current
			client.mu.Unlock()
			// The registry has seeds and an external subscription that this
			// handle never sends, so they must not keep its replay pending.
			if store.needsRegistrationReplay(g) {
				t.Fatal("a completed restricted pass is still pending")
			}
		})
	}
}

func TestRegistrationModeReducerWatchFailsOnARestrictedHandle(t *testing.T) {
	// No reducer runs, so a watch must fail instead of waiting forever.
	client, ctx, _ := modeClient(t, &supervisedKernel{}, WithRegistrationMode(RegistrationAtDeployment))
	store := openMode(t, ctx, client, "store")
	model := store.reducerPlansFor(store.definitionRoot())[0].Model().Identifier()
	if _, err := store.ReadModels().Watch(ctx, model); !errors.Is(err, readmodels.ErrInterrupted) {
		t.Fatal(err)
	}
}

func TestRegistrationModeStoreOptionOverridesClientDefault(t *testing.T) {
	t.Run("inline store on a restricted client", func(t *testing.T) {
		client, ctx, sent := modeClient(t, &supervisedKernel{}, WithRegistrationMode(RegistrationAtDeployment))
		store := openMode(t, ctx, client, "store", WithStoreRegistrationMode(RegistrationInline))
		assertInlineRegistration(t, sent)
		if store.RegistrationMode() != RegistrationInline {
			t.Fatal(store.RegistrationMode())
		}
	})
	t.Run("restricted store on an inline client", func(t *testing.T) {
		client, ctx, sent := modeClient(t, &supervisedKernel{})
		store := openMode(t, ctx, client, "foreign", WithStoreRegistrationMode(RegistrationAtDeployment))
		assertSent(t, sent, map[string]int{})
		if store.RegistrationMode() != RegistrationAtDeployment {
			t.Fatal(store.RegistrationMode())
		}
	})
}

func TestRegistrationModeHandlesAreSeparateInEitherOrder(t *testing.T) {
	restricted, inline := WithStoreRegistrationMode(RegistrationEventTypesOnly), WithStoreRegistrationMode(RegistrationInline)
	for _, tc := range []struct {
		name          string
		first, second StoreOption
	}{{"restricted first", restricted, inline}, {"inline first", inline, restricted}} {
		t.Run(tc.name, func(t *testing.T) {
			client, ctx, sent := modeClient(t, &supervisedKernel{})
			first := openMode(t, ctx, client, "store", tc.first)
			second := openMode(t, ctx, client, "store", tc.second)
			if first == second || first.RegistrationMode() == second.RegistrationMode() {
				t.Fatal("modes share a handle")
			}
			if openMode(t, ctx, client, "store", tc.first) != first || openMode(t, ctx, client, "store", tc.second) != second {
				t.Fatal("same mode returned another handle")
			}
			assertInlineRegistration(t, sent)
			if err := client.EvictEventStores(); err != nil {
				t.Fatal(err)
			}
			if openMode(t, ctx, client, "store", tc.first) == first || openMode(t, ctx, client, "store", tc.second) == second {
				t.Fatal("eviction kept a cached handle")
			}
		})
	}
}

func TestRegistrationModeEventTypeFailureIsReported(t *testing.T) {
	var refused atomic.Bool
	kernel := &supervisedKernel{registerEventTypes: func(context.Context, *eventtypes.RegisterEventTypesRequest) error {
		if refused.CompareAndSwap(false, true) {
			return status.Error(codes.InvalidArgument, "refused")
		}
		return nil
	}}
	client, ctx, _ := modeClient(t, kernel, WithRegistrationMode(RegistrationEventTypesOnly))
	_, err := client.EventStore(ctx, "store")
	var failure *RegistrationError
	if !errors.As(err, &failure) {
		t.Fatal(err)
	}
	last := failure.Outcome.Artifacts[len(failure.Outcome.Artifacts)-1]
	if last.Name != "event-types" || last.Failure == nil {
		t.Fatal(failure.Outcome)
	}
	openMode(t, ctx, client, "store")
}

func TestRegistrationModeRefusesRuntimeAdditions(t *testing.T) {
	event, err := events.Define[lifecycleEvent]()
	if err != nil {
		t.Fatal(err)
	}
	constraint, err := constraints.UniqueEventTypes(event.Descriptor()).Build()
	if err != nil {
		t.Fatal(err)
	}
	reactor, err := reactors.DefineHandler("late", func(context.Context, lifecycleEvent) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	// Real declarations: the refusal comes after the argument checks.
	model, err := RegisterReadModel[seededProjection](NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	folded, err := RegisterReadModel[seededFold](NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	reducer, err := reducers.DefineHandlers(folded, "late-reducer", []reducers.Handler{reducers.On(func(context.Context, lifecycleEvent, *seededFold, events.Context) (*seededFold, error) {
		return nil, nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range restrictedModes {
		t.Run(tc.name, func(t *testing.T) {
			client, ctx, sent := modeClient(t, &supervisedKernel{}, WithRegistrationMode(tc.mode))
			store := openMode(t, ctx, client, "store")
			revision := store.definitionRoot().revision
			_, constraintErr := store.RegisterConstraint(ctx, constraint)
			_, projectionErr := store.RegisterProjection(ctx, projections.ModelBound(model, projections.FromEvent(event)))
			_, reactorErr := store.RegisterReactor(ctx, reactor)
			_, reducerErr := store.RegisterReducer(ctx, reducer)
			for _, err := range []error{constraintErr, projectionErr, reactorErr, reducerErr} {
				if !errors.Is(err, ErrUnsupported) {
					t.Fatal(err)
				}
			}
			assertSent(t, sent, tc.catalog)
			if store.definitionRoot().revision != revision {
				t.Fatal("a refused addition was published")
			}
			// An Inline handle of the same store still accepts additions while
			// the restricted handle is cached.
			inline := openMode(t, ctx, client, "store", WithStoreRegistrationMode(RegistrationInline))
			if _, err := inline.RegisterReactor(ctx, reactor); err != nil {
				t.Fatal(err)
			}
			appendMode(t, ctx, store)
		})
	}
}

func TestRegistrationModeIdentitiesAreReady(t *testing.T) {
	// identityStore completes only the barrier a pass of its Inline handle
	// would, so the restricted handle must complete and check its own.
	k := identityHappyKernel()
	store, g := identityStore(t, identityConnection(t, k), WithRegistry(everyArtifactRegistry(t)))
	store.mode = RegistrationAtDeployment
	if _, err := store.register(t.Context(), g); err != nil {
		t.Fatal(err)
	}
	result, err := store.Identities().Rename(t.Context(), "subject", "new")
	if err != nil || result.Disposition != IdentityRenameObserved {
		t.Fatal(result, err)
	}
}

func TestRegistrationModeBranchInheritsTheMode(t *testing.T) {
	client, ctx, sent := modeClient(t, &supervisedKernel{}, WithRegistrationMode(RegistrationAtDeployment))
	store := openMode(t, ctx, client, "store", WithStoreRegistrationMode(RegistrationEventTypesOnly))
	name := branches.Name("feature")
	branch, err := (&Branch{owner: store.Branches(), name: name, namespace: "Default~Main~x"}).EventStore(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rehearsal, err := store.Branches().ForRehearsal(ctx, "trial")
	if err != nil {
		t.Fatal(err)
	}
	for _, scoped := range []*EventStore{branch, rehearsal} {
		if scoped.RegistrationMode() != RegistrationEventTypesOnly {
			t.Fatal(scoped.Namespace(), scoped.RegistrationMode())
		}
	}
	if branch.branch != name {
		t.Fatal("branch name lost", branch.branch)
	}
	if got := sent.snapshot(); got[projectioncontracts.Projections_Register_FullMethodName] != 0 {
		t.Fatal(got)
	}
}

func TestRegistrationModeRejectsUnknownValues(t *testing.T) {
	for _, mode := range []RegistrationMode{-1, RegistrationAtDeployment + 1} {
		if _, err := NewClient(WithRegistrationMode(mode)); !errors.Is(err, ErrInvalidConfiguration) {
			t.Fatal(mode, err)
		}
		client, ctx, sent := modeClient(t, &supervisedKernel{})
		if _, err := client.EventStore(ctx, "store", WithStoreRegistrationMode(mode)); !errors.Is(err, ErrInvalidConfiguration) {
			t.Fatal(mode, err)
		}
		client.mu.Lock()
		connected := client.current != nil
		client.mu.Unlock()
		if connected || len(sent.snapshot()) != 0 {
			t.Fatal("an unknown mode reached the network")
		}
	}
}
