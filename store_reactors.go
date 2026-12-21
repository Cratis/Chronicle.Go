// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"reflect"

	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/observerruntime"
	"github.com/cratis/chronicle.go/reactors"
	"github.com/cratis/chronicle.go/readmodels"
)

// reactorPlans returns the reactors admitted in this store's namespace; see
// admittedReactors for branches.
func (s *EventStore) reactorPlans() []*reactors.Plan {
	return admittedReactors(s.registeredReactorPlans(), s.namespace, s.branch)
}

// reactorPlansFor returns the reactors admitted in this namespace by one
// definition root, so a registration pass uses the reactor set of its own root.
func (s *EventStore) reactorPlansFor(root *definitionRoot) []*reactors.Plan {
	return admittedReactors(root.snapshot.reactors, s.namespace, s.branch)
}

// registeredReactorPlans reads the current store-wide root, which a runtime
// reactor addition replaces. Only a handle without a coordinator falls back to
// the client's prepared catalogs.
func (s *EventStore) registeredReactorPlans() []*reactors.Plan {
	if s.definitions != nil {
		return s.definitionRoot().snapshot.reactors
	}
	if plans, ok := s.client.reactors.stores[s.name]; ok {
		return plans
	}
	return s.client.reactors.defaults
}

func (s *EventStore) startReactors(ctx context.Context, g *generation, root *definitionRoot, waitReady bool) error {
	var plans []observerPlan
	for _, plan := range s.reactorPlansFor(root) {
		plans = append(plans, observerPlan{id: string(plan.Identifier()), logger: plan.Logger(), current: func() bool { return s.definitions.root == root }, operation: "reactor", open: func(ctx context.Context, g *generation, delivered func()) (observerStream, error) {
			runtime, err := observerruntime.Open(ctx, g.transport, g.id, s.name, s.namespace, plan, reactorStoreRuntime{s})
			if err == nil {
				runtime.EventTypes = s.catalog
				runtime.OnDelivered = delivered
			}
			stage := runtimeStage{name: "reactors", kind: runtimeReactorKind, id: string(plan.Identifier())}
			if err == nil {
				s.acknowledgeRuntimeStage(root, stage)
			} else {
				s.refuseRuntimeStage(g, root, stage, err)
			}
			return runtime, err
		}})
	}
	return s.reactors.start(ctx, g, waitReady, plans, s.client.config.observerRetry())
}

// UnregisterReactor disconnects and joins this store/namespace's reactor across
// current and retired generations. Unknown IDs are ignored. It retains the
// removal across reconnect; it does not remove persisted kernel state. Reconnect
// may overlap old and new generation delivery until old callbacks return, as in
// C#. A context error means cleanup is still joining. Do not synchronously
// unregister this reactor from its own callback.
func (s *EventStore) UnregisterReactor(ctx context.Context, id reactors.ID) error {
	for _, plan := range s.reactorPlans() {
		if plan.Identifier() == id {
			return s.reactors.unregister(ctx, string(id))
		}
	}
	return nil
}

type reactorStoreRuntime struct{ store *EventStore }

func (r reactorStoreRuntime) EventLog() reactors.EventAppender { return r.store.EventLog() }

func (r reactorStoreRuntime) Append(ctx context.Context, source events.SourceID, value any) error {
	result, err := r.store.EventLog().Append(ctx, source, value)
	if err != nil {
		return err
	}
	return result.Err()
}
func (r reactorStoreRuntime) ReadModel(ctx context.Context, _ readmodels.Descriptor, key readmodels.Key, typ reflect.Type) (any, error) {
	return r.store.ReadModels().GetValue(ctx, typ, key)
}
