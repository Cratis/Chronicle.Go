// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"fmt"
)

// RegistrationMode selects how much of the local registry a store handle
// registers with the kernel. It does not authorize or restrict any operation.
//
// A handle in either mode other than RegistrationInline is restricted: it runs
// no reactors, reducers, read-model reactors or other registry observers,
// registers no external subscriptions or seeds, and refuses runtime additions.
type RegistrationMode int

const (
	// RegistrationInline registers every artifact and runs the registry's
	// observers. It is the default.
	RegistrationInline RegistrationMode = iota
	// RegistrationEventTypesOnly registers the store, the namespace and the whole
	// local event type catalog, and nothing else.
	RegistrationEventTypesOnly
	// RegistrationAtDeployment sends no registration; a deployment step must
	// already have registered what the application uses.
	RegistrationAtDeployment
)

// WithRegistrationMode sets the client's default registration mode. The last
// value wins. An unknown value makes NewClient return ErrInvalidConfiguration.
func WithRegistrationMode(mode RegistrationMode) ClientOption {
	return func(c *clientConfig) { c.registrationMode = mode }
}

// WithStoreRegistrationMode overrides the client's registration mode for one
// store handle. Handles are cached per store, namespace and mode. An unknown
// value makes Client.EventStore return ErrInvalidConfiguration.
func WithStoreRegistrationMode(mode RegistrationMode) StoreOption {
	return func(c *storeConfig) { c.registrationMode = mode }
}

// RegistrationMode returns this handle's effective registration mode, which is
// fixed for the handle's lifetime.
func (s *EventStore) RegistrationMode() RegistrationMode { return s.mode }

func (m RegistrationMode) validate() error {
	if m < RegistrationInline || m > RegistrationAtDeployment {
		return fmt.Errorf("%w: unknown registration mode %d", ErrInvalidConfiguration, int(m))
	}
	return nil
}

// restricted reports whether this handle runs no observers and registers at most
// the store, namespace and event types.
func (s *storeOwner) restricted() bool { return s.mode != RegistrationInline }

// modeKey caches restricted handles apart from Inline ones, so a restricted
// handle can never be returned where an Inline one was asked for, or vice versa.
type modeKey struct {
	storeKey
	mode RegistrationMode
}

func (c *Client) cachedStoreLocked(key modeKey) *EventStore {
	if key.mode == RegistrationInline {
		return c.stores[key.storeKey]
	}
	return c.restrictedStores[key]
}

func (c *Client) cacheStoreLocked(key modeKey, store *EventStore) {
	if key.mode == RegistrationInline {
		c.stores[key.storeKey] = store
		return
	}
	if c.restrictedStores == nil {
		c.restrictedStores = make(map[modeKey]*EventStore)
	}
	c.restrictedStores[key] = store
}

func (c *Client) cachedOwnerLocked(key modeKey) *storeOwner {
	if key.mode == RegistrationInline {
		return c.storeOwners[key.storeKey]
	}
	return c.restrictedOwners[key]
}

func (c *Client) retainOwnerLocked(key modeKey, owner *storeOwner) {
	if key.mode == RegistrationInline {
		if c.storeOwners == nil {
			c.storeOwners = make(map[storeKey]*storeOwner)
		}
		c.storeOwners[key.storeKey] = owner
		return
	}
	if c.restrictedOwners == nil {
		c.restrictedOwners = make(map[modeKey]*storeOwner)
	}
	c.restrictedOwners[key] = owner
}

// ownersLocked returns every retained owner, whatever its mode.
func (c *Client) ownersLocked() []*storeOwner {
	owners := make([]*storeOwner, 0, len(c.storeOwners)+len(c.restrictedOwners))
	for _, owner := range c.storeOwners {
		owners = append(owners, owner)
	}
	for _, owner := range c.restrictedOwners {
		owners = append(owners, owner)
	}
	return owners
}

// barrierKey separates the namespace pass of each mode: a completed restricted
// pass must never satisfy an Inline handle of the same coordinate.
func (s *EventStore) barrierKey(revision uint64) string {
	key := registrationKey(s.name, s.namespace, revision)
	if s.restricted() {
		key = fmt.Sprintf("%s:mode:%d", key, int(s.mode))
	}
	return key
}

// restrictedStages is the whole pass of a restricted handle.
func (s *EventStore) restrictedStages(g *generation) []registrationStage {
	if s.mode == RegistrationAtDeployment {
		return nil
	}
	return s.catalogStages(g)
}

func (s *EventStore) runtimeAdditionRefusal() error {
	if !s.restricted() {
		return nil
	}
	return fmt.Errorf("%w: a restricted registration mode cannot add definitions at runtime", ErrUnsupported)
}

func runStages(ctx context.Context, stages []registrationStage) ([]ArtifactRegistration, error) {
	var artifacts []ArtifactRegistration
	for _, stage := range stages {
		if err := ctx.Err(); err != nil {
			return artifacts, err
		}
		err := stage.run(ctx)
		artifacts = append(artifacts, ArtifactRegistration{Name: stage.name, Failure: err})
		if err != nil {
			return artifacts, err
		}
	}
	return artifacts, nil
}
