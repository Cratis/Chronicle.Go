// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"

	"github.com/cratis/chronicle.go/constraints"
)

// ConstraintRegistration separates retained local publication from kernel acknowledgement.
type ConstraintRegistration struct {
	Published bool                // Published means the store-wide desired snapshot includes the constraint.
	Outcome   RegistrationOutcome // Outcome reports this namespace's registration pass.
}

// RegisterConstraint is a stub for the fail-first runtime constraint specs.
func (s *EventStore) RegisterConstraint(context.Context, constraints.Definition) (ConstraintRegistration, error) {
	return ConstraintRegistration{}, nil
}
