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
	"time"

	reactorcontracts "github.com/cratis/chronicle.go/contracts/observation/reactors"
	reducercontracts "github.com/cratis/chronicle.go/contracts/observation/reducers"
	projectioncontracts "github.com/cratis/chronicle.go/contracts/projections"
	modelcontracts "github.com/cratis/chronicle.go/contracts/readmodels"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"github.com/cratis/chronicle.go/graphs"
	"github.com/cratis/chronicle.go/internal/decision"
	"github.com/cratis/chronicle.go/reactors"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/cratis/chronicle.go/reducers"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type runtimeReducedModel struct {
	Name string `json:"name"`
}
type runtimeSecondReducedModel struct {
	Name string `json:"name"`
}
type runtimeCollectionReducedModel struct {
	Names []string `json:"names"`
}

type runtimeFold struct{}

func (*runtimeFold) OnProjectionOpened(e ProjectionOpened, _ *runtimeReducedModel) *runtimeReducedModel {
	return &runtimeReducedModel{Name: e.Name}
}

func runtimeReduction[M any](t *testing.T, model readmodels.Model[M], id reducers.ID, options ...reducers.Option) reducers.Declaration {
	t.Helper()
	declaration, err := reducers.DefineHandlers(model, id, []reducers.Handler{reducers.On(func(_ context.Context, _ ProjectionOpened, current *M, _ events.Context) (*M, error) {
		return current, nil
	})}, options...)
	if err != nil {
		t.Fatal(err)
	}
	return declaration
}

func runtimeReducerModel[M any](t *testing.T, opts ...readmodels.ModelOption) readmodels.Model[M] {
	t.Helper()
	model, err := readmodels.Define[M](opts...)
	if err != nil {
		t.Fatal(err)
	}
	return model
}

func runtimeReducerRegistry(t *testing.T) *Registry {
	t.Helper()
	registry, _ := projectionRegistry(t)
	model, err := RegisterReadModel[FoldTotal](registry)
	if err != nil {
		t.Fatal(err)
	}
	if err = RegisterReducerHandlers(registry, model, "startup-fold", []reducers.Handler{reducers.On(func(_ context.Context, _ ProjectionOpened, current *FoldTotal, _ events.Context) (*FoldTotal, error) {
		return current, nil
	})}); err != nil {
		t.Fatal(err)
	}
	return registry
}

type reducerDefinitionRPCs struct {
	mu          sync.Mutex
	models      []*modelcontracts.RegisterManyRequest
	projections []bool
	modelHook   func(context.Context, *modelcontracts.RegisterManyRequest, int) error
}

func (c *reducerDefinitionRPCs) attach(kernel *supervisedKernel) {
	kernel.readModels.(*readModelKernel).register = c.registerModels
	kernel.projections.(*projectionKernel).register = func(_ context.Context, request *projectioncontracts.RegisterRequest) error {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.projections = append(c.projections, request.FullSet)
		return nil
	}
}

func (c *reducerDefinitionRPCs) registerModels(ctx context.Context, request *modelcontracts.RegisterManyRequest) error {
	c.mu.Lock()
	c.models = append(c.models, request)
	count := len(c.models)
	c.mu.Unlock()
	if c.modelHook != nil {
		return c.modelHook(ctx, request, count)
	}
	return nil
}

func (c *reducerDefinitionRPCs) snapshot() ([]*modelcontracts.RegisterManyRequest, []bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.models), slices.Clone(c.projections)
}

func (c *reducerDefinitionRPCs) assert(t *testing.T, modelCalls int, fullSets ...bool) []*modelcontracts.RegisterManyRequest {
	t.Helper()
	models, projections := c.snapshot()
	if len(models) != modelCalls || !slices.Equal(projections, fullSets) {
		t.Fatalf("definition RPCs: read models=%d, projection fullSet flags=%v; want %d, %v", len(models), projections, modelCalls, fullSets)
	}
	return models
}

func newRuntimeReducerKernel() (*supervisedKernel, *reducerKernel) {
	server := &reducerKernel{registrations: make(chan *reducercontracts.RegisterReducer, 16)}
	kernel := runtimeKernel()
	kernel.reducers = server
	kernel.reactors = &openingReactorServer{registered: make(chan *reactorcontracts.RegisterReactor, 16)}
	return kernel, server
}

func runtimeReducerStore(t *testing.T, registry *Registry, kernel *supervisedKernel) (*Client, context.Context, *EventStore) {
	t.Helper()
	client, ctx := supervisionClient(t, kernel, WithRegistry(registry), singleRegistrationAttempt())
	store, err := client.EventStore(ctx, "store")
	if err != nil {
		t.Fatal(err)
	}
	return client, ctx, store
}

func requireReducerRegistration(t *testing.T, receipt ReducerRegistration, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	if !receipt.Published || !receipt.Outcome.IsSuccess() {
		t.Fatal(receipt)
	}
}

func TestRuntimeReducerAddedAfterConnectRegistersModelThenOpensAndSurvivesReconnect(t *testing.T) {
	kernel, server := newRuntimeReducerKernel()
	counts, entered, release := pauseSecondModelRPC(kernel)
	model := runtimeReducerModel[runtimeReducedModel](t)
	_, ctx, store := runtimeReducerStore(t, runtimeReducerRegistry(t), kernel)
	requireReducerOpen(t, ctx, server, "startup-fold", DefaultNamespace)
	declaration, constructors := factoryRuntimeReduction(t, model)
	done := make(chan error, 1)
	go func() { _, err := store.RegisterReducer(ctx, declaration); done <- err }()
	awaitBlockedModelRegistration(t, ctx, server, entered, done)
	close(release)
	if err := receiveOpening(t, ctx, done); err != nil {
		t.Fatal(err)
	}
	added := requireReducerOpen(t, ctx, server, "added", DefaultNamespace)
	if added.Reducer.ReadModel != string(model.Identifier()) || !added.Reducer.IsActive {
		t.Fatal(added)
	}
	requireOnlyReducerModel(t, counts.assert(t, 2, true)[1], model.Identifier(), "added")

	kernel.endStream <- status.Error(codes.Unavailable, "restart")
	requireReducerReopen(t, ctx, server, constructors)
	requests := counts.assert(t, 3, true, true)
	if !slices.ContainsFunc(requests[2].ReadModels, func(m *modelcontracts.ReadModelDefinition) bool {
		return m.Type.Identifier == string(model.Identifier())
	}) {
		t.Fatal("full reconnect model stage omitted runtime model")
	}
}

func pauseSecondModelRPC(kernel *supervisedKernel) (*reducerDefinitionRPCs, <-chan struct{}, chan<- struct{}) {
	entered, release := make(chan struct{}), make(chan struct{})
	counts := &reducerDefinitionRPCs{modelHook: func(ctx context.Context, _ *modelcontracts.RegisterManyRequest, n int) error {
		if n != 2 {
			return nil
		}
		close(entered)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	counts.attach(kernel)
	return counts, entered, release
}

func factoryRuntimeReduction(t *testing.T, model readmodels.Model[runtimeReducedModel]) (reducers.Declaration, *atomic.Int32) {
	t.Helper()
	var constructors atomic.Int32
	declaration, err := reducers.Define[*runtimeFold](model, func() *runtimeFold {
		constructors.Add(1)
		return &runtimeFold{}
	}, reducers.WithID("added"))
	if err != nil {
		t.Fatal(err)
	}
	return declaration, &constructors
}

func awaitBlockedModelRegistration(t *testing.T, ctx context.Context, server *reducerKernel, entered <-chan struct{}, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("reducer returned before model registration: %v", err)
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case got := <-server.registrations:
		t.Fatal("opened before model acknowledgement", got)
	default:
	}
}

func requireOnlyReducerModel(t *testing.T, request *modelcontracts.RegisterManyRequest, id readmodels.Identifier, observer string) {
	t.Helper()
	models := request.ReadModels
	if len(models) != 1 {
		t.Fatal(models)
	}
	if models[0].Type.Identifier != string(id) {
		t.Fatal(models[0])
	}
	if models[0].ObserverIdentifier != observer || models[0].ObserverType != modelcontracts.ReadModelObserverType_Reducer {
		t.Fatal(models[0])
	}
}

func requireReducerReopen(t *testing.T, ctx context.Context, server *reducerKernel, constructors *atomic.Int32) {
	t.Helper()
	seen := make([]string, 0, 2)
	for range 2 {
		seen = append(seen, receiveOpening(t, ctx, server.registrations).Reducer.ReducerId)
	}
	slices.Sort(seen)
	if !slices.Equal(seen, []string{"added", "startup-fold"}) || constructors.Load() != 0 {
		t.Fatal(seen, constructors.Load())
	}
}

func requireReducerOpen(t *testing.T, ctx context.Context, server *reducerKernel, id string, namespace Namespace) *reducercontracts.RegisterReducer {
	t.Helper()
	opening := receiveOpening(t, ctx, server.registrations)
	if opening.Reducer.ReducerId != id || opening.Namespace != string(namespace) {
		t.Fatal(opening)
	}
	return opening
}

func TestRuntimeReducerSendsNoProjectionRegistrationAndKeepsDefinitionRevision(t *testing.T) {
	kernel, _ := newRuntimeReducerKernel()
	counts := &reducerDefinitionRPCs{}
	counts.attach(kernel)
	_, ctx, store := runtimeReducerStore(t, runtimeReducerRegistry(t), kernel)
	before := store.definitionRoot()
	receipt, err := store.RegisterReducer(ctx, runtimeReduction(t, runtimeReducerModel[runtimeReducedModel](t), "added"))
	requireReducerRegistration(t, receipt, err)
	counts.assert(t, 2, true)
	if current := store.definitionRoot(); current.definitionRevision != before.definitionRevision || current.revision <= before.revision {
		t.Fatal("changed definition stage revision or did not publish")
	}
	if !slices.ContainsFunc(receipt.Outcome.Artifacts, func(a ArtifactRegistration) bool { return a.Name == "reducer-models" && a.Failure == nil }) {
		t.Fatal(receipt.Outcome)
	}
}

func TestRuntimeReducerOnlyModelUsesOnlyReducerModelsStage(t *testing.T) {
	registry := NewRegistry()
	if _, err := RegisterEvent[ProjectionOpened](registry); err != nil {
		t.Fatal(err)
	}
	kernel, _ := newRuntimeReducerKernel()
	counts := &reducerDefinitionRPCs{}
	counts.attach(kernel)
	_, ctx, store := runtimeReducerStore(t, registry, kernel)
	receipt, err := store.RegisterReducer(ctx, runtimeReduction(t, runtimeReducerModel[runtimeReducedModel](t), "added"))
	requireReducerRegistration(t, receipt, err)
	counts.assert(t, 1)
}

func TestRuntimeReducerDuringQueuedProjectionDeltaSendsOneDeltaAndNoFullSet(t *testing.T) {
	kernel, _ := newRuntimeReducerKernel()
	counts, entered, release := pauseSecondModelRPC(kernel)
	_, ctx, store := runtimeReducerStore(t, runtimeReducerRegistry(t), kernel)
	_, projection := runtimeModel(t)
	projectionDone := make(chan error, 1)
	go func() { _, err := store.RegisterProjection(ctx, projection); projectionDone <- err }()
	awaitSignal(t, ctx, entered)

	model := runtimeReducerModel[runtimeReducedModel](t)
	cancelPublishedReducer(t, ctx, store, runtimeReduction(t, model, "added"))
	close(release)
	if err := receiveOpening(t, ctx, projectionDone); err != nil {
		t.Fatal(err)
	}
	requireReducerWait(t, ctx, store)
	requireOnlyReducerModel(t, counts.assert(t, 3, true, false)[2], model.Identifier(), "added")
}

func cancelPublishedReducer(t *testing.T, ctx context.Context, store *EventStore, declaration reducers.Declaration) {
	t.Helper()
	reducerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	before := store.definitionRoot().revision
	type result struct {
		published bool
		err       error
	}
	done := make(chan result, 1)
	go func() {
		registration, err := store.RegisterReducer(reducerCtx, declaration)
		done <- result{registration.Published, err}
	}()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for store.definitionRoot().revision == before {
		select {
		case got := <-done:
			t.Fatal("reducer did not publish", got.err)
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	cancel()
	if got := receiveOpening(t, ctx, done); !got.published || !errors.Is(got.err, context.Canceled) {
		t.Fatal(got)
	}
}

func TestRuntimeReducerAfterLateAcknowledgedFullPassDoesNotResend(t *testing.T) {
	kernel, _ := newRuntimeReducerKernel()
	counts := &reducerDefinitionRPCs{}
	counts.attach(kernel)
	client, ctx, store := runtimeReducerStore(t, runtimeReducerRegistry(t), kernel)
	root, g := installUnacknowledgedProjectionRevision(t, store)
	if outcome := store.registerDefinitionStages(ctx, g, root, true); !outcome.IsSuccess() {
		t.Fatal(outcome)
	}
	for _, stage := range []string{"read-models", "projections"} {
		g.registrations.For(definitionStageKey(store.name, root.previous, stage, false)).Run(ctx, g.number, client.config.registrationRetry, retryRegistration,
			func(context.Context) ([]ArtifactRegistration, error) {
				return []ArtifactRegistration{{Name: stage}}, nil
			})
	}
	receipt, err := store.RegisterReducer(ctx, runtimeReduction(t, runtimeReducerModel[runtimeReducedModel](t), "added"))
	requireReducerRegistration(t, receipt, err)
	counts.assert(t, 3, true, true)
}

func TestRuntimeReducerReactorAndProjectionConcurrentAddsAllPublishWithoutFullSet(t *testing.T) {
	kernel, _ := newRuntimeReducerKernel()
	counts := &reducerDefinitionRPCs{}
	counts.attach(kernel)
	_, ctx, store := runtimeReducerStore(t, runtimeReducerRegistry(t), kernel)
	m1, m2 := runtimeReducerModel[runtimeReducedModel](t), runtimeReducerModel[runtimeSecondReducedModel](t)
	first, second := runtimeReduction(t, m1, "one"), runtimeReduction(t, m2, "two")
	reactor := runtimeReactor(t, "reactor")
	_, projection := runtimeModel(t)
	var wg sync.WaitGroup
	for _, add := range []func() (bool, error){
		func() (bool, error) { r, err := store.RegisterReducer(ctx, first); return r.Published, err },
		func() (bool, error) { r, err := store.RegisterReducer(ctx, second); return r.Published, err },
		func() (bool, error) { r, err := store.RegisterProjection(ctx, projection); return r.Published, err },
		func() (bool, error) { r, err := store.RegisterReactor(ctx, reactor); return r.Published, err },
	} {
		wg.Go(func() {
			if published, err := add(); !published || err != nil {
				t.Error(published, err)
			}
		})
	}
	wg.Wait()
	requireMixedReducerRPCs(t, counts, m1.Identifier(), m2.Identifier())
	snapshot := store.definitionRoot().snapshot
	if got := [3]int{len(snapshot.reducers), len(snapshot.reactors), len(snapshot.projections)}; got != [3]int{3, 1, 2} {
		t.Fatal("lost concurrent publication", got)
	}
}

func requireMixedReducerRPCs(t *testing.T, counts *reducerDefinitionRPCs, one, two readmodels.Identifier) {
	t.Helper()
	models, calls := counts.snapshot()
	if !slices.Equal(calls, []bool{true, false}) {
		t.Fatalf("projection FullSet flags %v; want [true false]", calls)
	}
	if len(models) < 3 || len(models) > 4 {
		t.Fatalf("%d read-model calls; want 3–4", len(models))
	}
	// Depending on scheduling, the older reducer revision may also dispatch
	// its single-model batch. There must be exactly one batch for both.
	cumulative := 0
	for _, request := range models {
		if hasBothReducerModels(request, one, two) {
			cumulative++
		}
	}
	if cumulative != 1 {
		t.Fatalf("got %d cumulative reducer-model batches; want 1", cumulative)
	}
}

func hasBothReducerModels(request *modelcontracts.RegisterManyRequest, one, two readmodels.Identifier) bool {
	if len(request.ReadModels) != 2 {
		return false
	}
	ids := []string{request.ReadModels[0].Type.Identifier, request.ReadModels[1].Type.Identifier}
	return slices.Contains(ids, string(one)) && slices.Contains(ids, string(two))
}

func TestRuntimeReducerPublishedFailureRetainsAndWaitForRegistrationRetries(t *testing.T) {
	kernel, server := newRuntimeReducerKernel()
	counts := &reducerDefinitionRPCs{modelHook: func(_ context.Context, _ *modelcontracts.RegisterManyRequest, n int) error {
		if n == 2 {
			return status.Error(codes.Unavailable, "try again")
		}
		return nil
	}}
	counts.attach(kernel)
	_, ctx, store := runtimeReducerStore(t, runtimeReducerRegistry(t), kernel)
	receiveOpening(t, ctx, server.registrations)
	declaration := runtimeReduction(t, runtimeReducerModel[runtimeReducedModel](t), "added")
	receipt, err := store.RegisterReducer(ctx, declaration)
	if !receipt.Published || err == nil {
		t.Fatal(receipt, err)
	}
	if !slices.ContainsFunc(receipt.Outcome.Artifacts, func(a ArtifactRegistration) bool { return a.Name == "reducer-models" && a.Failure != nil }) {
		t.Fatal(receipt.Outcome)
	}
	requireReducerWait(t, ctx, store)
	requireReducerOpen(t, ctx, server, "added", DefaultNamespace)
	requireReducerRefusal(t, ctx, store, declaration, ErrInvalidConfiguration)
	counts.assert(t, 3, true)
}

func TestRuntimeReducerCancellationBeforePublicationChangesNothing(t *testing.T) {
	kernel, _ := newRuntimeReducerKernel()
	_, ctx, store := runtimeReducerStore(t, runtimeReducerRegistry(t), kernel)
	declaration := runtimeReduction(t, runtimeReducerModel[runtimeReducedModel](t), "added")
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	requireReducerRefusal(t, canceled, store, declaration, context.Canceled)
	store.client.mu.Lock()
	store.definitions.destructiveUnknown = true
	store.client.mu.Unlock()
	requireReducerRefusal(t, ctx, store, declaration, ErrDestructiveRegistrationUnknown)
}

func TestRuntimeReducerRefusesConflictsAndUnsupportedShapesWithoutPublication(t *testing.T) {
	registry, projection := runtimeReducerConflictRegistry(t)
	ctx, store := runtimeReducerConflictStore(t, registry)
	projectionID := reducers.ID(store.Projections()[0].Identifier())
	for _, tc := range runtimeReducerConflictCases(t, projection, projectionID) {
		t.Run(tc.name, func(t *testing.T) {
			requireReducerRefusal(t, ctx, store, tc.declaration, tc.want)
		})
	}
	if err := store.UnregisterReducer(ctx, "startup-fold"); err != nil {
		t.Fatal(err)
	}
	model := runtimeReducerModel[runtimeReducedModel](t)
	requireReducerRefusal(t, ctx, store, runtimeReduction(t, model, "startup-fold"), ErrInvalidConfiguration)
}

func runtimeReducerConflictRegistry(t *testing.T) (*Registry, readmodels.Model[ProjectionModel]) {
	t.Helper()
	registry := runtimeReducerRegistry(t)
	_, projectionModel := projectionRegistry(t)
	if err := RegisterReactorHandler(registry, "startup-reactor", func(context.Context, ProjectionOpened) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := RegisterReadModelReactorHandlers(registry, "model-watcher", projectionModel, []reactors.ReadModelHandler{reactors.ReadModelOn(readmodels.Added, func(*ProjectionModel) {})}); err != nil {
		t.Fatal(err)
	}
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
	return registry, projectionModel
}

func runtimeReducerConflictStore(t *testing.T, registry *Registry) (context.Context, *EventStore) {
	t.Helper()
	kernel, _ := newRuntimeReducerKernel()
	_, watcher := newModelReactorKernel()
	kernel.readModels = watcher
	client, ctx := supervisionClient(t, kernel, WithRegistry(registry), WithDefaultGraphSinkType(graphs.InMemoryGraph))
	go func() {
		select {
		case session := <-watcher.sessions:
			session.messages <- &modelcontracts.ReadModelChangeset{Subscribed: true}
		case <-ctx.Done():
		}
	}()
	store, err := client.EventStore(ctx, "store")
	if err != nil {
		t.Fatal(err)
	}
	return ctx, store
}

type reducerRefusalCase struct {
	name        string
	declaration reducers.Declaration
	want        error
}

func runtimeReducerConflictCases(t *testing.T, projectionModel readmodels.Model[ProjectionModel], projectionID reducers.ID) []reducerRefusalCase {
	t.Helper()
	model := runtimeReducerModel[runtimeReducedModel](t)
	return []reducerRefusalCase{
		{"reactor", runtimeReduction(t, model, "startup-reactor"), ErrInvalidConfiguration},
		{"projection", runtimeReduction(t, model, projectionID), ErrInvalidConfiguration},
		{"graph observer", runtimeReduction(t, model, "People"), ErrInvalidConfiguration},
		{"graph model", runtimeReduction(t, runtimeReducerModel[runtimeReducedModel](t, readmodels.WithIdentifier("People")), "different"), ErrInvalidConfiguration},
		{"graph container", runtimeReduction(t, runtimeReducerModel[runtimeReducedModel](t, readmodels.WithContainerName("People")), "different"), ErrInvalidConfiguration},
		{"read-model reactor", runtimeReduction(t, model, "model-watcher"), ErrInvalidConfiguration},
		{"registered reducer", runtimeReduction(t, model, "startup-fold"), ErrInvalidConfiguration},
		{"model type", runtimeReduction(t, projectionModel, "duplicate"), ErrInvalidConfiguration},
		{"model ID", runtimeReduction(t, runtimeReducerModel[runtimeReducedModel](t, readmodels.WithIdentifier(projectionModel.Identifier())), "duplicate"), ErrInvalidConfiguration},
		{"container", runtimeReduction(t, runtimeReducerModel[runtimeReducedModel](t, readmodels.WithContainerName(projectionModel.Descriptor().ContainerName())), "duplicate"), ErrInvalidConfiguration},
		{"passive reducer", runtimeReduction(t, model, "passive", reducers.Passive()), ErrUnsupported},
		{"passive model", runtimeReduction(t, runtimeReducerModel[runtimeReducedModel](t, readmodels.Passive()), "passive"), ErrUnsupported},
		{"protected", runtimeReduction(t, runtimeReducerModel[runtimeReducedModel](t, readmodels.WithPII("name")), "protected"), ErrUnsupported},
		{"collection", runtimeReduction(t, runtimeReducerModel[runtimeCollectionReducedModel](t), "collection"), ErrUnsupported},
		{"inbox", runtimeReduction(t, model, "inbox", reducers.WithEventSequence("inbox-other")), ErrUnsupported},
		{"cross-store", runtimeReduction(t, model, "cross", reducers.WithSourceStore("other")), ErrUnsupported},
	}
}

func requireReducerRefusal(t *testing.T, ctx context.Context, store *EventStore, declaration reducers.Declaration, want error) {
	t.Helper()
	before := store.definitionRoot()
	result, err := store.RegisterReducer(ctx, declaration)
	if !errors.Is(err, want) || result.Published {
		t.Fatalf("got %v, %v; want unpublished with %v", result, err, want)
	}
	if store.definitionRoot() != before {
		t.Fatal("refused registration changed the store's definitions")
	}
}

func TestRuntimeReducerPublicationStalesGuardsAndNewReaderSeesModel(t *testing.T) {
	kernel, _ := newRuntimeReducerKernel()
	client, ctx, store := runtimeReducerStore(t, runtimeReducerRegistry(t), kernel)
	old := store.ReadModels()
	catalog := store.definitionRoot().decisions
	model := runtimeReducerModel[runtimeReducedModel](t)
	token := decision.Issue(decision.Evidence{Target: decision.Target{Client: client, Store: string(store.name), Namespace: string(store.namespace), Sequence: string(events.EventLog)}, Model: string(store.Projections()[0].Model().Identifier()), Key: "key", Types: []events.TypeRef{{ID: "ProjectionOpened", Generation: 1}}, Catalog: catalog, Epoch: catalog.ExpectedEpoch, Generation: 1, Check: func() error { return nil }})
	receipt, err := store.RegisterReducer(ctx, runtimeReduction(t, model, "added"))
	requireReducerRegistration(t, receipt, err)
	target := (&clientTransport{client: client, store: store}).DecisionTarget(events.EventLog)
	if err := decision.Enroll(token, target, store, func(*decision.Guard) error { return nil }); !errors.Is(err, decision.ErrStale) {
		t.Fatal(err)
	}
	_, oldHas := old.Catalog().LookupIdentifier(model.Identifier())
	_, newHas := store.ReadModels().Catalog().LookupIdentifier(model.Identifier())
	if oldHas || !newHas {
		t.Fatal("reader catalog was not replaced", oldHas, newHas)
	}
}

func TestRuntimeReducerAttachesToOtherCachedNamespaceOnItsNextPass(t *testing.T) {
	kernel, server := newRuntimeReducerKernel()
	client, ctx, one := runtimeReducerStore(t, runtimeReducerRegistry(t), kernel)
	two, err := client.EventStore(ctx, "store", WithNamespace("two"))
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		receiveOpening(t, ctx, server.registrations)
	}
	receipt, err := one.RegisterReducer(ctx, runtimeReduction(t, runtimeReducerModel[runtimeReducedModel](t), "added"))
	requireReducerRegistration(t, receipt, err)
	requireReducerOpen(t, ctx, server, "added", DefaultNamespace)
	requireReducerWait(t, ctx, two)
	requireReducerOpen(t, ctx, server, "added", "two")
}

func requireReducerWait(t *testing.T, ctx context.Context, store *EventStore) {
	t.Helper()
	if outcome, err := store.WaitForRegistration(ctx); err != nil || !outcome.IsSuccess() {
		t.Fatal(outcome, err)
	}
}

func requirePermanentRuntimeRefusal(t *testing.T, published bool, outcome RegistrationOutcome, err error, stage string, code codes.Code) {
	t.Helper()
	var refusal *RegistrationError
	if published || !errors.As(err, &refusal) || status.Code(err) != code {
		t.Errorf("published=%v, err=%v; want an unpublished registration refusal (%v)", published, err, code)
	}
	if !slices.ContainsFunc(outcome.Artifacts, func(a ArtifactRegistration) bool {
		return a.Name == stage && status.Code(a.Failure) == code
	}) {
		t.Errorf("missing %s refusal in %+v", stage, outcome)
	}
}

func requireRuntimeAppend(t *testing.T, ctx context.Context, store *EventStore, event any) {
	t.Helper()
	result, err := store.EventLog().Append(ctx, "source", event, eventsequences.WithScope(eventsequences.Scope{Expectation: eventsequences.NoCheck()}))
	if err != nil {
		t.Fatal(err)
	}
	if err = result.Err(); err != nil {
		t.Fatal(err)
	}
}

func TestRuntimeReducerPermanentRefusalRollsBackAndAppendsProceed(t *testing.T) {
	kernel, _ := newRuntimeReducerKernel()
	counts := &reducerDefinitionRPCs{modelHook: func(_ context.Context, _ *modelcontracts.RegisterManyRequest, n int) error {
		if n == 2 {
			return status.Error(codes.FailedPrecondition, "refused")
		}
		return nil
	}}
	counts.attach(kernel)
	_, ctx, store := runtimeReducerStore(t, runtimeReducerRegistry(t), kernel)
	before := store.definitionRoot().revision
	model := runtimeReducerModel[runtimeReducedModel](t)
	declaration := runtimeReduction(t, model, "added")
	result, err := store.RegisterReducer(ctx, declaration)
	requirePermanentRuntimeRefusal(t, result.Published, result.Outcome, err, "reducer-models", codes.FailedPrecondition)
	requireRolledBackReducer(t, store, before+1, model.Identifier())
	requireRuntimeAppend(t, ctx, store, ProjectionOpened{})
	requireReducerWait(t, ctx, store)
	result, err = store.RegisterReducer(ctx, declaration)
	requireReducerRegistration(t, result, err)
}

func requireRolledBackReducer(t *testing.T, store *EventStore, publishedRevision uint64, models ...readmodels.Identifier) {
	t.Helper()
	if revision := store.definitionRoot().revision; revision <= publishedRevision {
		t.Errorf("rollback revision %d does not follow publication %d", revision, publishedRevision)
	}
	for _, model := range models {
		if _, found := store.ReadModels().Catalog().LookupIdentifier(model); found {
			t.Errorf("refused model %q retained", model)
		}
	}
}

type runtimeReducerResult struct {
	registration ReducerRegistration
	err          error
}

func startRuntimeReduction(ctx context.Context, store *EventStore, declaration reducers.Declaration) <-chan runtimeReducerResult {
	done := make(chan runtimeReducerResult, 1)
	go func() {
		registration, err := store.RegisterReducer(ctx, declaration)
		done <- runtimeReducerResult{registration, err}
	}()
	return done
}

func waitForRuntimeRevision(t *testing.T, ctx context.Context, store *EventStore, revision uint64) {
	t.Helper()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for store.definitionRoot().revision < revision {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("revision never reached %d: %v", revision, ctx.Err())
		}
	}
}

func pauseRefusedModelRPC(kernel *supervisedKernel, model readmodels.Identifier) (<-chan struct{}, func()) {
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	counts := &reducerDefinitionRPCs{modelHook: func(ctx context.Context, request *modelcontracts.RegisterManyRequest, n int) error {
		if n == 2 {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if slices.ContainsFunc(request.ReadModels, func(m *modelcontracts.ReadModelDefinition) bool { return m.Type.Identifier == string(model) }) {
			return status.Error(codes.FailedPrecondition, "refused")
		}
		return nil
	}}
	counts.attach(kernel)
	return entered, func() { releaseOnce.Do(func() { close(release) }) }
}

func TestRuntimeReducerRefusalLeavesLaterAdditionRegistered(t *testing.T) {
	kernel, _ := newRuntimeReducerKernel()
	one, two := runtimeReducerModel[runtimeReducedModel](t), runtimeReducerModel[runtimeSecondReducedModel](t)
	entered, release := pauseRefusedModelRPC(kernel, one.Identifier())
	_, ctx, store := runtimeReducerStore(t, runtimeReducerRegistry(t), kernel)
	defer release()
	before := store.definitionRoot().revision
	first := startRuntimeReduction(ctx, store, runtimeReduction(t, one, "one"))
	awaitSignal(t, ctx, entered)
	second := startRuntimeReduction(ctx, store, runtimeReduction(t, two, "two"))
	waitForRuntimeRevision(t, ctx, store, before+2)
	release()
	refused := receiveOpening(t, ctx, first)
	requirePermanentRuntimeRefusal(t, refused.registration.Published, refused.registration.Outcome, refused.err, "reducer-models", codes.FailedPrecondition)
	var rollback *RegistrationError
	if err := refused.registration.Wait(ctx); !errors.As(err, &rollback) || status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("refused reducer disposition = %v", err)
	}
	added := receiveOpening(t, ctx, second)
	requireReducerRegistration(t, added.registration, added.err)
	if err := added.registration.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	requireRolledBackReducer(t, store, before+2, one.Identifier())
	if _, found := store.ReadModels().Catalog().LookupIdentifier(two.Identifier()); !found {
		t.Fatal("later reducer model not retained")
	}
	requireRuntimeAppend(t, ctx, store, ProjectionOpened{})
}

func TestRuntimeReducerPermanentRefusalAfterCallerCancelStillRollsBack(t *testing.T) {
	kernel, _ := newRuntimeReducerKernel()
	model := runtimeReducerModel[runtimeReducedModel](t)
	entered, release := pauseRefusedModelRPC(kernel, model.Identifier())
	_, ctx, store := runtimeReducerStore(t, runtimeReducerRegistry(t), kernel)
	defer release()
	before := store.definitionRoot().revision
	caller, cancel := context.WithCancel(ctx)
	defer cancel()
	done := startRuntimeReduction(caller, store, runtimeReduction(t, model, "added"))
	awaitSignal(t, ctx, entered)
	cancel()
	if result := receiveOpening(t, ctx, done); !errors.Is(result.err, context.Canceled) {
		t.Fatal(result)
	}
	release()
	rollbackCtx, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	waitForRuntimeRevision(t, rollbackCtx, store, before+2)
	requireRolledBackReducer(t, store, before+1, model.Identifier())
	requireRuntimeAppend(t, ctx, store, ProjectionOpened{})
}

func TestRuntimeReducerAcknowledgedThenRefusedOnReconnectKeepsExistingFailure(t *testing.T) {
	kernel, _ := newRuntimeReducerKernel()
	refused := make(chan struct{}, 1)
	counts := &reducerDefinitionRPCs{modelHook: func(_ context.Context, _ *modelcontracts.RegisterManyRequest, n int) error {
		if n > 2 {
			select {
			case refused <- struct{}{}:
			default:
			}
			return status.Error(codes.FailedPrecondition, "refused")
		}
		return nil
	}}
	counts.attach(kernel)
	_, ctx, store := runtimeReducerStore(t, runtimeReducerRegistry(t), kernel)
	model := runtimeReducerModel[runtimeReducedModel](t)
	result, err := store.RegisterReducer(ctx, runtimeReduction(t, model, "added"))
	requireReducerRegistration(t, result, err)
	root := store.definitionRoot()
	kernel.endStream <- status.Error(codes.Unavailable, "restart")
	awaitSignal(t, ctx, refused)
	if _, err := store.WaitForRegistration(ctx); status.Code(err) != codes.FailedPrecondition || store.definitionRoot() != root {
		t.Fatalf("previously acknowledged addition was not retained with the reconnect failure: %v", err)
	}
}

func TestRuntimeReducerReconnectSendsEachModelOnce(t *testing.T) {
	kernel, server := newRuntimeReducerKernel()
	counts := &reducerDefinitionRPCs{}
	counts.attach(kernel)
	_, ctx, store := runtimeReducerStore(t, runtimeReducerRegistry(t), kernel)
	requireReducerOpen(t, ctx, server, "startup-fold", DefaultNamespace)
	declaration, constructors := factoryRuntimeReduction(t, runtimeReducerModel[runtimeReducedModel](t))
	result, err := store.RegisterReducer(ctx, declaration)
	requireReducerRegistration(t, result, err)
	requireReducerOpen(t, ctx, server, "added", DefaultNamespace)
	before, _ := counts.snapshot()
	kernel.endStream <- status.Error(codes.Unavailable, "restart")
	requireReducerReopen(t, ctx, server, constructors)
	after, _ := counts.snapshot()
	seen := make(map[string]int)
	for _, request := range after[len(before):] {
		for _, model := range request.ReadModels {
			seen[model.Type.Identifier]++
		}
	}
	for _, model := range store.ReadModels().Catalog().Descriptors() {
		if n := seen[string(model.Identifier())]; n != 1 {
			t.Errorf("reconnect sent model %q %d times; want once", model.Identifier(), n)
		}
	}
}

func TestRuntimeReducerRefusedWithSkipKeepAliveBeforePublication(t *testing.T) {
	store, ctx, startup := runtimeStoreSkippingSession(t)
	before := store.definitionRoot().revision
	result, err := store.RegisterReducer(ctx, runtimeReduction(t, runtimeReducerModel[runtimeReducedModel](t), "added"))
	requireSkipKeepAliveRefusal(t, err, startup, result.Published, before, store)
}

func TestRuntimeReducerCloseCancelsAndJoinsDispatch(t *testing.T) {
	kernel, _ := newRuntimeReducerKernel()
	entered, canceled := make(chan struct{}), make(chan struct{})
	counts := &reducerDefinitionRPCs{modelHook: func(ctx context.Context, _ *modelcontracts.RegisterManyRequest, n int) error {
		if n == 2 {
			close(entered)
			<-ctx.Done()
			close(canceled)
			return ctx.Err()
		}
		return nil
	}}
	counts.attach(kernel)
	client, ctx, store := runtimeReducerStore(t, runtimeReducerRegistry(t), kernel)
	model := runtimeReducerModel[runtimeReducedModel](t)
	caller, cancel := context.WithCancel(ctx)
	defer cancel()
	done := startRuntimeReduction(caller, store, runtimeReduction(t, model, "added"))
	awaitSignal(t, ctx, entered)
	cancel()
	if result := receiveOpening(t, ctx, done); !errors.Is(result.err, context.Canceled) {
		t.Fatal(result)
	}
	select {
	case <-canceled:
		t.Error("dispatch canceled by the caller before Close")
	default:
	}
	if err := client.CloseContext(ctx); err != nil {
		t.Fatal(err)
	}
	awaitSignal(t, ctx, canceled)
	if _, found := store.ReadModels().Catalog().LookupIdentifier(model.Identifier()); !found {
		t.Fatal("transport cancellation rolled back the addition")
	}
}
