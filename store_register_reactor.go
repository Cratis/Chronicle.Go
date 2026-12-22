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
	"github.com/cratis/chronicle.go/reactors"
)

// ReactorRegistration separates retained local publication from observer
// attachment. Published remains true after cancellation or remote failure.
type ReactorRegistration struct {
	Published bool                // Published means the store-wide desired snapshot includes the reactor.
	Outcome   RegistrationOutcome // Outcome is this namespace's registration pass: the observer Open was sent, not accepted by the kernel.
	receipt   *runtimeAddition
}

// Wait reports the addition's disposition, not observer attachment. It returns
// nil once registered, a *RegistrationError after rollback, or ErrNotPublished
// if no publication occurred. It returns ctx.Err() or ErrClosed if waiting ends
// before settlement. Wait starts no registration work; use WaitForRegistration to retry.
func (r ReactorRegistration) Wait(ctx context.Context) error { return r.receipt.wait(ctx) }

// RegisterReactor adds one new reactor to this store at runtime, from the
// declaration's own compiled plan. It adds no read model or projection and sends
// no definition RPC of its own, but its registration pass replays any outstanding
// definitions (a queued or failed earlier addition, or a reconnect), which can
// surface ErrDestructiveRegistrationUnknown from that replay. It is refused after
// that error like every other addition.
//
// The reactor is published store-wide. When admitted in this handle's namespace,
// Outcome succeeds once the observer's registration has been sent. A branch
// skips reactors without RunsInBranch and can return a successful pass while
// the receipt remains pending. Other cached namespaces of the store attach on
// their next registration pass (Ready, WaitForRegistration or reconnect replay).
// The reactor is retained across
// reconnect without running its constructor again, and UnregisterReactor applies
// locally. A reactor that is already registered, or was unregistered, is a
// conflict; replacement is unsupported, as are sources other than this store's
// event log or an explicit inbox sequence (ErrUnsupported). Publication
// invalidates every previously issued decision guard in this store.
//
// Cancellation before publication changes nothing. After publication the
// addition survives cancellation and uncertain outcomes. A confirmed opening
// refusal rolls back the unacknowledged addition and returns Published=false.
// A reactor subscribing to a historical generation of a protected identity
// requires a verified Chronicle 19.181.3 or later; otherwise registration
// returns ErrUnsupported without retaining the addition.
func (s *EventStore) RegisterReactor(ctx context.Context, declaration reactors.Declaration) (result ReactorRegistration, err error) {
	if s == nil || s.storeOwner == nil || s.client == nil || s.definitions == nil || nilValue(ctx) || declaration.Identifier() == "" {
		return result, ErrInvalidConfiguration
	}
	if err = ctx.Err(); err != nil {
		return result, err
	}
	if err = s.runtimeAdditionRefusal(); err != nil {
		return result, err
	}
	if s.client.config.skipKeepAlive {
		return result, skipKeepAliveObserverError()
	}
	if err = s.waitDefinitionFlight(ctx); err != nil {
		return result, err
	}
	base := s.definitionRoot()
	if err = validateReactorAddition(base.snapshot, string(declaration.Identifier())); err != nil {
		return result, err
	}
	var plan *reactors.Plan
	err = artifacts.Protect("reactor", "runtime preparation", func() error {
		var prepareErr error
		plan, prepareErr = s.prepareReactorAddition(declaration, base)
		return prepareErr
	})
	if err != nil {
		return result, err
	}
	if plan.RequiresGenerationRelease() {
		if err := kernelcapability.Precheck(ctx, &clientTransport{client: s.client}, kernelcapability.NeedProtectedGenerations); err != nil {
			return result, err
		}
	}
	result.Published, result.Outcome, result.receipt, err = s.publishDefinitionRoot(ctx, runtimeAddition{kind: runtimeReactorKind, id: string(plan.Identifier())}, func(base *definitionRoot) (*definitionRoot, error) {
		if err := validateReactorAddition(base.snapshot, string(plan.Identifier())); err != nil {
			return nil, err
		}
		snapshot := base.snapshot
		snapshot.reactors = append(slices.Clone(base.snapshot.reactors), plan)
		return base.next(snapshot, s.definitions.clock), nil
	})
	return result, err
}

// prepareReactorAddition compiles through the startup compiler against the
// catalogs of the base root. Later runtime additions only add to those
// catalogs, so a plan compiled against an earlier root stays valid.
func (s *EventStore) prepareReactorAddition(declaration reactors.Declaration, base *definitionRoot) (*reactors.Plan, error) {
	output := s.client.registryOutput
	if selected := s.client.storeRegistryOutputs[s.name]; selected != nil {
		output = selected
	}
	plan, err := reactors.CompileWithExtensions(declaration, base.snapshot.events, base.snapshot.models, s.client.config.reactorServices, output.reactorMiddlewares, output.reactorSideEffects)
	if err != nil {
		return nil, err
	}
	plan = plan.ForStore(string(s.name))
	if plan.SourceStore() != "" && plan.SourceStore() != string(s.name) || strings.HasPrefix(string(plan.EventSequence()), events.InboxPrefix) {
		return nil, fmt.Errorf("%w: runtime reactor cross-store or inbox source", ErrUnsupported)
	}
	return plan, nil
}

func validateReactorAddition(snapshot registrySnapshot, id string) error {
	conflict := func() error { return fmt.Errorf("%w: observer identity already registered", ErrInvalidConfiguration) }
	for _, existing := range snapshot.projections {
		if existing.Identifier() == id {
			return conflict()
		}
	}
	// A graph is an event-log projection under its graph name, so it shares the
	// kernel observer key with a reactor of the same name.
	for _, existing := range snapshot.graphs {
		if existing.Name() == id {
			return conflict()
		}
	}
	for _, existing := range snapshot.reactors {
		if string(existing.Identifier()) == id {
			return conflict()
		}
	}
	for _, existing := range snapshot.reducers {
		if string(existing.Identifier()) == id {
			return conflict()
		}
	}
	for _, existing := range snapshot.readModelReactors {
		if string(existing.Identifier()) == id {
			return conflict()
		}
	}
	return nil
}
