// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"

	"github.com/cratis/chronicle.go/readmodels"
)

// publishDefinitionRoot publishes the root compose derives from the current
// store root and awaits this namespace's registration pass. compose is
// callback-free and is repeated when the root or an in-flight registration
// changed; an error it returns ends the attempt before publication. Publication
// invalidates every previously issued decision guard in this store. Published
// stays true after cancellation or remote failure, because the addition is retained.
func (s *EventStore) publishDefinitionRoot(ctx context.Context, compose func(base *definitionRoot) (*definitionRoot, error)) (published bool, outcome RegistrationOutcome, err error) {
	for {
		if err = s.waitDefinitionFlight(ctx); err != nil {
			return false, outcome, err
		}
		base := s.definitionRoot()
		root, err := compose(base)
		if err != nil {
			return false, outcome, err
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
					return false, outcome, err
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
				return false, outcome, err
			}
			if s.definitions.root != base || s.definitions.flight {
				s.client.mu.Unlock()
				break
			}
			complete := true
			for _, store := range s.client.storeOwners {
				if store.name == s.name && readers[store] == nil {
					complete = false
					break
				}
			}
			if !complete {
				s.client.mu.Unlock()
				continue
			}
			// Fixed expected epochs make even old readers unable to mint current
			// evidence. Invalidation precedes visibility of every new reader/root.
			s.definitions.clock.Store(root.revision)
			s.definitions.root = root
			for store, service := range readers {
				store.latestReaders, store.readerRoot = service, root
			}
			s.definitions.notifyLocked()
			s.client.mu.Unlock()
			outcome, err = s.waitForRegistration(ctx, true)
			s.client.mu.Lock()
			unknown := s.definitions.destructiveUnknown
			s.client.mu.Unlock()
			if unknown {
				err = errors.Join(err, ErrDestructiveRegistrationUnknown)
			}
			return true, outcome, err
		}
	}
}
