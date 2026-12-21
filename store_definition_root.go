// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/cratis/chronicle.go/internal/decision"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/readmodels"
)

// ErrDestructiveRegistrationUnknown refuses new definitions after a dispatched
// cumulative registration has an unknown outcome. Later acknowledgements do not
// clear it or prove remote quiescence. Ordinary registration/readiness is unchanged.
var ErrDestructiveRegistrationUnknown = errors.New("chronicle: destructive registration outcome unknown; new definitions refused")

var errDefinitionSuperseded = errors.New("chronicle: definition snapshot superseded before dispatch")

type definitionRoot struct {
	revision  uint64
	snapshot  registrySnapshot
	decisions *decision.Catalog
	// definitionRevision keys the read-model and projection stages. Other
	// additions inherit it to reuse their acknowledgements. previous is the
	// preceding definition revision, and delta the definition added at
	// definitionRevision.
	definitionRevision uint64
	previous           uint64
	delta              projections.Definition
	// constraintRevision keys the constraints stage and is never zero.
	// Constraint-only additions leave definitionRevision unchanged.
	constraintRevision uint64
	constraintRollback uint64
	// reducerRevision keys the most recent reducer-models stage; zero means none.
	reducerRevision uint64
	reducerRollback uint64
	// reducerModels contains all runtime-added reducer models in publication order.
	reducerModels []readmodels.Descriptor
}

// definitionCoordinator exists before the first registration and survives failed
// handle acquisition and transport generations. All transitions use Client.mu.
// It coordinates this client only, not independent clients with the same owner.
type definitionCoordinator struct {
	root               *definitionRoot
	clock              *atomic.Uint64
	flight             bool
	destructiveUnknown bool
	changed            chan struct{}
	pending            []*runtimeAddition
	runtimeDispatch    chan struct{} // Serializes owned definition dispatch through disposition.
}

func (d *definitionCoordinator) notifyLocked() {
	close(d.changed)
	d.changed = make(chan struct{})
}

// storeOwnerSnapshot includes detached coordinates for local publication. It
// must never drive Ready or automatic generation replay. Joining active resources
// remains owned by generation work/observer groups, not by cache enumeration.
func (c *Client) storeOwnerSnapshot() []*storeOwner {
	c.mu.Lock()
	defer c.mu.Unlock()
	owners := make([]*storeOwner, 0, len(c.storeOwners))
	for _, owner := range c.storeOwners {
		owners = append(owners, owner)
	}
	return owners
}

func (c *Client) definitionsLocked(name StoreName) (*definitionCoordinator, error) {
	if d := c.definitions[name]; d != nil {
		return d, nil
	}
	snapshot, err := c.initialStoreSnapshotLocked(name)
	if err != nil {
		return nil, err
	}
	clock := &atomic.Uint64{}
	clock.Store(1)
	d := &definitionCoordinator{clock: clock, changed: make(chan struct{})}
	d.root = newDefinitionRoot(snapshot, clock, 1)
	if c.definitions == nil {
		c.definitions = make(map[StoreName]*definitionCoordinator)
	}
	c.definitions[name] = d
	return d, nil
}

func newDefinitionRoot(snapshot registrySnapshot, clock *atomic.Uint64, revision uint64) *definitionRoot {
	catalog := decision.NewCatalog(nil, snapshot.events)
	catalog.Epoch, catalog.ExpectedEpoch = clock, revision
	for _, definition := range snapshot.projections {
		catalog.Projections = append(catalog.Projections, definition.KernelDefinition())
	}
	return &definitionRoot{revision: revision, definitionRevision: revision, constraintRevision: revision, snapshot: snapshot, decisions: catalog}
}

func (base *definitionRoot) next(snapshot registrySnapshot, clock *atomic.Uint64) *definitionRoot {
	root := newDefinitionRoot(snapshot, clock, base.revision+1)
	root.definitionRevision, root.previous, root.delta = base.definitionRevision, base.previous, base.delta
	root.constraintRevision, root.constraintRollback = base.constraintRevision, base.constraintRollback
	root.reducerRevision, root.reducerRollback, root.reducerModels = base.reducerRevision, base.reducerRollback, base.reducerModels
	return root
}

func (root *definitionRoot) registersDefinitionReadModels() bool {
	if root.reducerRevision == 0 {
		return registersReadModels(root.snapshot)
	}
	// On a store with no ordinary definitions, reducer additions only need
	// their own stage; do not create a read-models stage on an unchanged key.
	return len(root.snapshot.graphs) != 0 || len(root.snapshot.models.Descriptors()) > len(root.reducerModels)
}

func (s *EventStore) definitionRoot() *definitionRoot {
	s.client.mu.Lock()
	defer s.client.mu.Unlock()
	return s.definitions.root
}

func definitionStageKey(name StoreName, revision uint64, stage string, full bool) string {
	return fmt.Sprintf("%s:%q:%d:%t", stage, name, revision, full)
}

func (s *EventStore) definitionCurrent(root *definitionRoot) bool {
	s.client.mu.Lock()
	defer s.client.mu.Unlock()
	return s.definitions.root == root
}

// definitionRevisionCurrent reports whether root still carries the store's
// current read models and projections. Other additions can supersede the root
// identity without changing that revision. Observer readiness fences on root
// identity (definitionCurrent).
func (s *EventStore) definitionRevisionCurrent(root *definitionRoot) bool {
	s.client.mu.Lock()
	defer s.client.mu.Unlock()
	return s.definitions.root.definitionRevision == root.definitionRevision
}

func (s *EventStore) waitDefinitionFlight(ctx context.Context) error {
	for {
		s.client.mu.Lock()
		if s.client.closed {
			s.client.mu.Unlock()
			return ErrClosed
		}
		if err := ctx.Err(); err != nil {
			s.client.mu.Unlock()
			return err
		}
		if s.definitions.destructiveUnknown {
			s.client.mu.Unlock()
			return ErrDestructiveRegistrationUnknown
		}
		flight, changed := s.definitions.flight, s.definitions.changed
		s.client.mu.Unlock()
		if !flight {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.client.life.Done():
			return ErrClosed
		case <-changed:
		}
	}
}
