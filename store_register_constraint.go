// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/cratis/chronicle.go/constraints"
	"github.com/cratis/chronicle.go/internal/kernelcapability"
)

// ConstraintRegistration separates retained local publication from kernel acknowledgement.
type ConstraintRegistration struct {
	Published bool                // Published means the store-wide desired snapshot includes the constraint.
	Outcome   RegistrationOutcome // Outcome reports this namespace's registration pass.
	receipt   *runtimeAddition
}

// Wait reports the addition's disposition, not observer attachment. It returns
// nil once registered, a *RegistrationError after rollback, or ErrNotPublished
// if no publication occurred. It returns ctx.Err() or ErrClosed if waiting ends
// before settlement. Wait starts no registration work; use WaitForRegistration to retry.
func (r ConstraintRegistration) Wait(ctx context.Context) error { return r.receipt.wait(ctx) }

// RegisterConstraint adds a built constraint whose events are already registered
// for this store. The kernel holds definitions per event store, across namespaces.
// Replacement and removal are unsupported. Publication invalidates this store's
// decision guards. Cancellation before publication changes nothing; after
// publication a confirmed refusal rolls back the unacknowledged addition and
// returns Published=false. Retry a retained addition with WaitForRegistration.
// A successful outcome acknowledges persistence, not completion of reindexing.
func (s *EventStore) RegisterConstraint(ctx context.Context, definition constraints.Definition) (ConstraintRegistration, error) {
	if !s.validConstraintRegistrationTarget(ctx, definition) {
		return ConstraintRegistration{}, ErrInvalidConfiguration
	}
	if err := ctx.Err(); err != nil {
		return ConstraintRegistration{}, err
	}
	if err := s.runtimeAdditionRefusal(); err != nil {
		return ConstraintRegistration{}, err
	}
	if err := s.waitDefinitionFlight(ctx); err != nil {
		return ConstraintRegistration{}, err
	}
	prepared, err := prepareConstraintAddition(s.definitionRoot(), definition)
	if err != nil {
		return ConstraintRegistration{}, err
	}
	if prepared.Kind() == constraints.ClosesStreamConstraint {
		// Check the connected generation before changing the desired definitions.
		// The registration pass checks again if the generation changes.
		if err := kernelcapability.Precheck(ctx, &clientTransport{client: s.client}, kernelcapability.NeedClosesStreamConstraints); err != nil {
			return ConstraintRegistration{}, err
		}
	}
	published, outcome, receipt, err := s.publishDefinitionRoot(ctx, runtimeAddition{kind: runtimeConstraintKind, id: prepared.Name()}, func(base *definitionRoot) (*definitionRoot, error) {
		return s.composeConstraintAddition(base, prepared)
	})
	return ConstraintRegistration{Published: published, Outcome: outcome, receipt: receipt}, err
}

func (s *EventStore) validConstraintRegistrationTarget(ctx context.Context, definition constraints.Definition) bool {
	if s == nil || s.storeOwner == nil || s.client == nil || s.definitions == nil {
		return false
	}
	return !nilValue(ctx) && strings.TrimSpace(definition.Name()) != ""
}

func prepareConstraintAddition(base *definitionRoot, definition constraints.Definition) (constraints.Definition, error) {
	if err := validateConstraintAddition(base.snapshot.constraints, definition.Name()); err != nil {
		return constraints.Definition{}, err
	}
	catalog := base.snapshot.events
	descriptors := catalog.Descriptors()
	referenced := append(definition.EventTypes(), definition.RemovalTypes()...)
	for _, field := range definition.Fields() {
		referenced = append(referenced, field.Event)
	}
	for _, descriptor := range referenced {
		if !containsConstraintEvent(descriptors, descriptor) {
			return constraints.Definition{}, fmt.Errorf("%w: constraint %q references unregistered event %q", ErrInvalidConfiguration, definition.Name(), descriptor.Ref().ID)
		}
	}
	return definition.Rebind(catalog)
}

func (s *EventStore) composeConstraintAddition(base *definitionRoot, definition constraints.Definition) (*definitionRoot, error) {
	snapshot := base.snapshot
	if err := validateConstraintAddition(snapshot.constraints, definition.Name()); err != nil {
		return nil, err
	}
	snapshot.constraints = append(slices.Clone(snapshot.constraints), definition)
	root := base.next(snapshot, s.definitions.clock)
	root.constraintRevision = root.revision
	return root, nil
}

func validateConstraintAddition(definitions []constraints.Definition, name string) error {
	if slices.ContainsFunc(definitions, func(existing constraints.Definition) bool { return existing.Name() == name }) {
		return fmt.Errorf("%w: duplicate constraint name %q", ErrInvalidConfiguration, name)
	}
	return nil
}
