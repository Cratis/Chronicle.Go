// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicletest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/serialization"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// InMemoryEventStore owns a production client over private in-memory event
// storage. Pass Store to the code under test. Reactors, reducers, projections,
// and seeds in the registry are accepted but not registered. No observers run
// and no seeds are stored, although client preparation can invoke seeders to
// compile seed definitions. Get on a passive reducer and counted GetAll on any
// reducer fold the stored events; other projection and reducer reads are not
// supported. Watch returns readmodels.ErrInterrupted for a materialized reducer
// and chronicle.ErrUnsupported for a passive one. Client and Store are borrowed
// until Close.
type InMemoryEventStore struct {
	// Client is the owned production client; do not replace it. Use it to open
	// other stores and namespaces over the same storage.
	Client *chronicle.Client
	// Store is the event store named by Config, valid until Close.
	Store          *chronicle.EventStore
	closeTransport func() error
	closeOnce      sync.Once
	closeError     error
}

// OpenInMemoryEventStore opens a store with config.Registry using event-types-only
// registration. Registry reactors, reducers, and projections are not registered
// or run as observers, and no seeds are registered or applied. Appends that need
// constraint or concurrency enforcement, and appends of an event type registered
// with several generations, return chronicle.ErrUnsupported without storing
// anything. Protected event registrations are refused with
// chronicle.ErrUnsupported. The Kernel engine and any connection string are
// rejected with chronicle.ErrInvalidConfiguration. The caller must call Close.
func OpenInMemoryEventStore(ctx context.Context, config Config) (*InMemoryEventStore, error) {
	if config.Engine != Substitute || config.ConnectionString != "" {
		return nil, fmt.Errorf("%w: an in-memory event store does not use a kernel connection", chronicle.ErrInvalidConfiguration)
	}
	config, options, err := configuration(config)
	if err != nil {
		return nil, err
	}
	kernel := newSubstituteKernel()
	kernel.now = time.Now
	transport := memoryTransport{kernel.connect()}
	result := &InMemoryEventStore{closeTransport: func() error {
		err := transport.Close()
		kernel.events = nil // Close has joined all calls.
		return err
	}}
	options = append(options, substituteOptions(transport)...)
	options = append(options, chronicle.WithRegistrationMode(chronicle.RegistrationEventTypesOnly))
	result.Client, err = chronicle.NewClient(options...)
	if err == nil {
		kernel.refused, err = validateMemoryArtifacts(result.Client, config.Store)
	}
	if err == nil {
		result.Store, err = result.Client.EventStore(ctx, config.Store, chronicle.WithNamespace(config.Namespace))
	}
	if err != nil {
		return nil, errors.Join(err, result.Close())
	}
	return result, nil
}

// validateMemoryArtifacts returns the event types whose appends need behavior the
// store lacks. Config supplies one registry, so its naming-bound types apply to
// all store handles. Protection cannot be applied to stored payloads and is an error.
func validateMemoryArtifacts(client *chronicle.Client, store chronicle.StoreName) (map[events.TypeID]string, error) {
	artifacts, err := client.Artifacts(store)
	if err != nil {
		return nil, err
	}
	refused := make(map[events.TypeID]string)
	registered := make(map[events.TypeID]bool)
	for _, event := range artifacts.Events.Descriptors() {
		// Without migration a reader of another generation would silently see zero values.
		if registered[event.Ref().ID] {
			refused[event.Ref().ID] = "event migration"
		}
		registered[event.Ref().ID] = true
		protected, err := serialization.ProtectionRoots(event.Schema())
		if err != nil || len(protected) != 0 {
			return nil, fmt.Errorf("%w: cannot store protected event type %q in memory", chronicle.ErrUnsupported, event.Ref().ID)
		}
	}
	for _, definition := range artifacts.Constraints {
		participants := definition.EventTypes()
		if len(participants) == 0 {
			return nil, fmt.Errorf("%w: constraint %q has no identifiable event types", chronicle.ErrUnsupported, definition.Name())
		}
		for _, event := range append(participants, definition.RemovalTypes()...) {
			refused[event.Ref().ID] = "constraint enforcement"
		}
	}
	return refused, nil
}

// NewInMemoryEventStore opens an in-memory event store for t, fails t if it cannot
// be opened, and closes it when t finishes.
func NewInMemoryEventStore(t testing.TB, config Config) *InMemoryEventStore {
	t.Helper()
	store, err := OpenInMemoryEventStore(t.Context(), config)
	if err != nil {
		constructionFailure(t, err)
	}
	cleanup(t, store.Close)
	return store
}

// Fidelity reports which behavior this store does not reproduce.
func (s *InMemoryEventStore) Fidelity() Fidelity { return localFidelity() }

// Close stops the client and discards all stored events. It is safe to call
// concurrently and more than once; every call returns the first call's result.
func (s *InMemoryEventStore) Close() error {
	s.closeOnce.Do(func() {
		if s.Client != nil {
			s.closeError = s.Client.Close()
		}
		if s.closeTransport != nil {
			s.closeError = errors.Join(s.closeError, s.closeTransport())
		}
	})
	return s.closeError
}

// memoryTransport distinguishes a local refusal from a write with an unknown
// outcome. Unlike a remote server, the substitute only returns Unimplemented
// for missing handlers or before doing any work in a handler.
type memoryTransport struct{ *substituteTransport }

func (t memoryTransport) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	err := t.substituteTransport.Invoke(ctx, method, args, reply, opts...)
	if status.Code(err) == codes.Unimplemented {
		return &faults.BeforeDispatch{Cause: errors.Join(chronicle.ErrUnsupported, err)}
	}
	return err
}
