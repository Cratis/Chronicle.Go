// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"
	"slices"

	"github.com/cratis/chronicle.go/readmodels"
)

// publishDefinitionRoot publishes the root compose derives from the current
// store root and awaits this namespace's registration pass. compose is
// callback-free and is repeated when the root or an in-flight registration
// changed; an error it returns ends the attempt before publication. Publication
// invalidates every previously issued decision guard in this store. Published
// remains true on cancellation or an uncertain outcome; a known refusal can roll it back.
func (s *EventStore) publishDefinitionRoot(ctx context.Context, addition runtimeAddition, compose func(base *definitionRoot) (*definitionRoot, error)) (published bool, outcome RegistrationOutcome, receipt *runtimeAddition, err error) {
	for {
		if err = s.waitDefinitionFlight(ctx); err != nil {
			return false, outcome, nil, err
		}
		base := s.definitionRoot()
		root, err := compose(base)
		if err != nil {
			return false, outcome, nil, err
		}
		// Prepare namespace readers outside the publication lock. If acquisition
		// adds a namespace, repeat this callback-free composition, not preparation.
		readers := make(map[*storeOwner]*readmodels.Service)
		for {
			for _, store := range s.client.storeOwnerSnapshot() {
				if store.name != s.name || readers[store] != nil {
					continue
				}
				readers[store], err = (&EventStore{storeOwner: store}).readersFor(root)
				if err != nil {
					return false, outcome, nil, err
				}
			}
			s.client.mu.Lock()
			switch {
			case s.client.closed:
				err = ErrClosed
			case ctx.Err() != nil:
				err = ctx.Err()
			case s.definitions.destructiveUnknown:
				err = ErrDestructiveRegistrationUnknown
			}
			if err != nil {
				s.client.mu.Unlock()
				return false, outcome, nil, err
			}
			if s.definitions.root != base || s.definitions.flight {
				s.client.mu.Unlock()
				break
			}
			complete := true
			for _, store := range s.client.ownersLocked() {
				if store.name == s.name && readers[store] == nil {
					complete = false
					break
				}
			}
			if !complete {
				s.client.mu.Unlock()
				continue
			}
			s.publishRuntimeAdditionLocked(&addition, root)
			s.publishReadersLocked(root, readers)
			s.client.mu.Unlock()
			return s.waitForPublication(ctx, &addition)
		}
	}
}

func (s *EventStore) waitForPublication(ctx context.Context, addition *runtimeAddition) (bool, RegistrationOutcome, *runtimeAddition, error) {
	outcome, err := s.waitForRegistration(ctx, addition)
	s.client.mu.Lock()
	unknown, failure := s.definitions.destructiveUnknown, addition.failureLocked()
	s.client.mu.Unlock()
	if ctx.Err() == nil && failure != nil {
		refused := !errors.Is(failure.Failure, ErrProjectionRegistrationOutcomeUnknown)
		// A concurrent pass may have discarded this addition before this
		// caller registered its root. Do not return replacement success.
		if refused || !errors.Is(err, ErrProjectionRegistrationOutcomeUnknown) {
			outcome = *failure
			outcome.Artifacts = slices.Clone(failure.Artifacts)
			err = &RegistrationError{Outcome: *failure}
		}
		if refused {
			return false, outcome, addition, err
		}
	}
	if canceled := ctx.Err(); canceled != nil {
		err = canceled
	}
	if unknown {
		err = errors.Join(err, ErrDestructiveRegistrationUnknown)
	}
	return true, outcome, addition, err
}

// publishRuntimeAdditionLocked initializes a receipt under the publication lock.
func (s *EventStore) publishRuntimeAdditionLocked(addition *runtimeAddition, root *definitionRoot) {
	addition.revision = root.revision
	addition.ready = make(chan struct{})
	addition.client = s.client
	s.definitions.pending = append(s.definitions.pending, addition)
}

// publishReadersLocked invalidates prior guards before exposing any new reader or root.
func (s *EventStore) publishReadersLocked(root *definitionRoot, readers map[*storeOwner]*readmodels.Service) {
	s.definitions.clock.Store(root.revision)
	s.definitions.root = root
	for store, service := range readers {
		store.latestReaders, store.readerRoot = service, root
	}
	s.definitions.notifyLocked()
}
