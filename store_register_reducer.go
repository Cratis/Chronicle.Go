// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/artifacts"
	"github.com/cratis/chronicle.go/internal/kernelcapability"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/cratis/chronicle.go/reducers"
)

// ReducerRegistration separates retained local publication from observer attachment.
type ReducerRegistration struct {
	Published bool                // Published means the store-wide desired snapshot includes the reducer and its model.
	Outcome   RegistrationOutcome // Outcome reports this namespace's pass: the model was acknowledged and the observer Open sent on success.
	receipt   *runtimeAddition
}

// Wait reports the addition's disposition, not observer attachment. It returns
// nil once registered, a *RegistrationError after rollback, or ErrNotPublished
// if no publication occurred. It returns ctx.Err() or ErrClosed if waiting ends
// before settlement. Wait starts no registration work; use WaitForRegistration to retry.
func (r ReducerRegistration) Wait(ctx context.Context) error { return r.receipt.wait(ctx) }

// RegisterReducer adds one reducer and its new scalar, unprotected, non-passive
// read model to this store at runtime. Replacement and cross-store or inbox
// sources are unsupported. Publication invalidates this store's decision guards.
// The model is registered before the observer opens in this namespace; other
// namespaces attach on their next registration pass. Reconnect reuses the compiled
// plan. UnregisterReducer stops the observer locally without releasing its identity.
//
// The registration pass also replays outstanding definitions and can surface
// ErrDestructiveRegistrationUnknown. New additions are refused after that error.
// Cancellation before publication changes nothing. After publication the addition
// is retained on cancellation or an uncertain outcome. A confirmed model refusal
// rolls back the unacknowledged addition and returns Published=false.
// A streaming reducer subscribing to a historical generation of a protected identity
// requires a verified Chronicle 19.181.3 or later; otherwise registration
// returns ErrUnsupported without retaining the addition.
func (s *EventStore) RegisterReducer(ctx context.Context, declaration reducers.Declaration) (ReducerRegistration, error) {
	if !s.validReducerRegistrationTarget(ctx, declaration) {
		return ReducerRegistration{}, ErrInvalidConfiguration
	}
	if err := ctx.Err(); err != nil {
		return ReducerRegistration{}, err
	}
	if err := s.runtimeAdditionRefusal(); err != nil {
		return ReducerRegistration{}, err
	}
	if s.client.config.skipKeepAlive {
		return ReducerRegistration{}, skipKeepAliveObserverError()
	}
	if err := s.waitDefinitionFlight(ctx); err != nil {
		return ReducerRegistration{}, err
	}
	plan, err := s.compileRuntimeReducer(declaration, s.definitionRoot())
	if err != nil {
		return ReducerRegistration{}, err
	}
	if plan.RequiresGenerationRelease() && !plan.IsPassive() {
		if err := kernelcapability.Precheck(ctx, &clientTransport{client: s.client}, kernelcapability.NeedProtectedGenerations); err != nil {
			return ReducerRegistration{}, err
		}
	}
	published, outcome, receipt, err := s.publishDefinitionRoot(ctx, runtimeAddition{kind: runtimeReducerKind, id: string(plan.Identifier()), model: plan.Model().Identifier()}, func(base *definitionRoot) (*definitionRoot, error) {
		return s.composeReducerAddition(base, plan)
	})
	return ReducerRegistration{Published: published, Outcome: outcome, receipt: receipt}, err
}

func (s *EventStore) validReducerRegistrationTarget(ctx context.Context, declaration reducers.Declaration) bool {
	if s == nil || s.storeOwner == nil {
		return false
	}
	if s.client == nil || s.definitions == nil {
		return false
	}
	return !nilValue(ctx) && declaration.Identifier() != "" && declaration.Model().GoType() != nil
}

func (s *EventStore) compileRuntimeReducer(declaration reducers.Declaration, base *definitionRoot) (*reducers.Plan, error) {
	if err := validateReducerAddition(base.snapshot, string(declaration.Identifier()), declaration.Model()); err != nil {
		return nil, err
	}
	var plan *reducers.Plan
	err := artifacts.Protect("reducer", "runtime preparation", func() error {
		var err error
		plan, err = s.prepareReducerAddition(declaration, base)
		return err
	})
	return plan, err
}

func (s *EventStore) prepareReducerAddition(declaration reducers.Declaration, base *definitionRoot) (*reducers.Plan, error) {
	model, err := declaration.Model().WithNamingPolicy(s.client.config.naming)
	if err != nil {
		return nil, err
	}
	model, err = model.WithDefaultSinkType(s.client.config.defaultSinkType)
	if err != nil {
		return nil, err
	}
	if err := ordinaryModel(model); err != nil {
		return nil, err
	}
	if model.Sink().Type == readmodels.NoSink {
		return nil, fmt.Errorf("%w: runtime passive reducer", ErrUnsupported)
	}
	models, err := readmodels.NewCatalog(append(base.snapshot.models.Descriptors(), model)...)
	if err != nil {
		return nil, err
	}
	plan, err := reducers.Compile(declaration, base.snapshot.events, models, s.client.config.reactorServices)
	if err != nil {
		return nil, err
	}
	return s.bindRuntimeReducer(plan)
}

func (s *EventStore) bindRuntimeReducer(plan *reducers.Plan) (*reducers.Plan, error) {
	plan, err := plan.ForStore(string(s.name))
	if err != nil {
		return nil, err
	}
	if source := plan.SourceStore(); source != "" && source != string(s.name) {
		return nil, fmt.Errorf("%w: runtime reducer cross-store source", ErrUnsupported)
	}
	if strings.HasPrefix(string(plan.EventSequence()), events.InboxPrefix) {
		return nil, fmt.Errorf("%w: runtime reducer inbox source", ErrUnsupported)
	}
	if plan.IsPassive() {
		return nil, fmt.Errorf("%w: runtime passive reducer", ErrUnsupported)
	}
	return plan, plan.Model().ValidateProducer()
}

func (s *EventStore) composeReducerAddition(base *definitionRoot, plan *reducers.Plan) (*definitionRoot, error) {
	model := plan.Model()
	if err := validateReducerAddition(base.snapshot, string(plan.Identifier()), model); err != nil {
		return nil, err
	}
	snapshot := base.snapshot
	var err error
	snapshot.models, err = readmodels.NewCatalog(append(snapshot.models.Descriptors(), model)...)
	if err != nil {
		return nil, err
	}
	snapshot.reducers = append(slices.Clone(snapshot.reducers), plan)
	root := base.next(snapshot, s.definitions.clock)
	root.reducerRevision = root.revision
	root.reducerModels = append(slices.Clone(base.reducerModels), model)
	return root, nil
}

func validateReducerAddition(snapshot registrySnapshot, id string, model readmodels.Descriptor) error {
	if reducerModelConflicts(snapshot.models.Descriptors(), id, model) {
		return fmt.Errorf("%w: runtime model identity, container or producer already registered", ErrInvalidConfiguration)
	}
	for _, graph := range snapshot.graphs {
		// Graphs use their name as both the read-model ID and container.
		if graph.Name() == string(model.Identifier()) || graph.Name() == model.ContainerName() {
			return fmt.Errorf("%w: runtime model conflicts with a graph model", ErrInvalidConfiguration)
		}
	}
	return validateReactorAddition(snapshot, id)
}

func reducerModelConflicts(models []readmodels.Descriptor, id string, model readmodels.Descriptor) bool {
	return slices.ContainsFunc(models, func(existing readmodels.Descriptor) bool {
		_, producer := existing.Observer()
		return existing.Identifier() == model.Identifier() || existing.GoType() == model.GoType() ||
			existing.ContainerName() == model.ContainerName() || producer == id
	})
}
