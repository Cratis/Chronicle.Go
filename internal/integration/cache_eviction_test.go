//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"context"
	"crypto/tls"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/contracts/clients"
	"github.com/cratis/chronicle.go/contracts/observation"
	reactorcontracts "github.com/cratis/chronicle.go/contracts/observation/reactors"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

type evictionHeartbeatStream struct {
	grpc.ClientStream
	once      sync.Once
	connected chan<- string
}

func (s *evictionHeartbeatStream) RecvMsg(value any) error {
	err := s.ClientStream.RecvMsg(value)
	if err == nil {
		s.once.Do(func() {
			var id string
			if alive, ok := value.(*clients.ConnectionKeepAlive); ok {
				id = alive.GetConnectionId()
			}
			select {
			case s.connected <- id:
			case <-s.Context().Done():
			}
		})
	}
	return err
}

func TestKernelCacheEvictionRetainsWatchAndExplicitReconnect(t *testing.T) {
	f := newKernelFixture(t)
	f.storeName = chronicle.StoreName("go-evict-" + uuid.NewString())
	uri, err := chronicle.ParseConnectionString(f.endpoint)
	if err != nil {
		t.Fatal(err)
	}
	relay := newRelay(t, uri.Addresses()[0].String())
	connected := make(chan string, 4)
	var streams atomic.Int32
	conn, err := grpc.NewClient(relay.listener.Addr().String(), grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: true})), grpc.WithDisableRetry(), // Test-owned local TLS endpoint.
		grpc.WithStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, options ...grpc.CallOption) (grpc.ClientStream, error) {
			stream, err := streamer(ctx, desc, cc, method, options...)
			if err == nil && method == reactorcontracts.Reactors_Observe_FullMethodName {
				streams.Add(1)
			}
			if err == nil && method == clients.ConnectionService_Connect_FullMethodName {
				return &evictionHeartbeatStream{ClientStream: stream, connected: connected}, nil
			}
			return stream, err
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	registry := chronicle.NewRegistry()
	if _, err := chronicle.RegisterEvent[WatchedPersonNamed](registry); err != nil {
		t.Fatal(err)
	}
	model, err := chronicle.RegisterReadModel[WatchedPerson](registry)
	if err != nil {
		t.Fatal(err)
	}
	handled := make(chan string, 8)
	if err := chronicle.RegisterReactorHandler(registry, "eviction", func(ctx context.Context, value WatchedPersonNamed) error {
		select {
		case handled <- value.Name:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}); err != nil {
		t.Fatal(err)
	}
	client := f.client(registry, chronicle.WithGRPCConnection(conn), chronicle.WithConnectionString("chronicle://"+relay.listener.Addr().String()))
	select {
	case <-connected:
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	old, err := client.EventStore(f.ctx, f.storeName)
	if err != nil {
		t.Fatal(err)
	}
	before, err := old.WaitForRegistration(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	// The reactor stream is open, but the kernel subscribes it asynchronously.
	// Wait for the subscription so the appends below exercise live delivery
	// rather than a catch-up. This wait does not prevent the redelivery tracked
	// in https://github.com/Cratis/Chronicle.Go/issues/85; awaitReactorHandled
	// in observe does. Whether live delivery still needs it is unverified.
	awaitObserversObserving(t, f, old.Namespace(), append([]string{"eviction", string(model.Identifier())}, eventLogStatisticsObservers...)...)
	reader := readmodels.For(old.ReadModels(), model)
	watch, err := reader.Watch(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = watch.Close() }()
	observed := make(map[string]bool)
	observe := func(store *chronicle.EventStore, subscription *readmodels.Subscription[readmodels.Change[WatchedPerson]], name string, allowRedelivery bool) {
		t.Helper()
		position := appendSuccessfully(t, f.ctx, store, "person", WatchedPersonNamed{Name: name}).Position
		change, err := subscription.Recv()
		if err != nil || change.Value.Name != name || change.Key != "person" {
			t.Fatal("watch delivery", change, err)
		}
		duplicates := 0
		if allowRedelivery {
			defer func() { t.Logf("reactor redeliveries after explicit reconnect: %d", duplicates) }()
		}
		for {
			select {
			case got := <-handled:
				// Reactor delivery is at-least-once: after reconnect, tolerate only
				// events already observed here. awaitReactorHandled below removes
				// the known cause (https://github.com/Cratis/Chronicle.Go/issues/85).
				if allowRedelivery && observed[got] {
					duplicates++
					continue
				}
				if got != name {
					t.Fatal("reactor delivery", got, name)
				}
				observed[got] = true
				// The handler ran, but the kernel advances the reactor only when its
				// result arrives. A cut before then loses the in-flight result, and
				// the kernel correctly redelivers the event to the next generation.
				awaitReactorHandled(t, f, store.Namespace(), "eviction", uint64(*position))
				return
			case <-f.ctx.Done():
				t.Fatal(f.ctx.Err())
			}
		}
	}
	observe(old, watch, "before", false)
	if err := client.EvictEventStores(); err != nil {
		t.Fatal(err)
	}
	fresh, err := client.EventStore(f.ctx, f.storeName)
	if err != nil || fresh == old || fresh.Name() != old.Name() || fresh.Namespace() != old.Namespace() {
		t.Fatal("cache facade", err)
	}
	observe(fresh, watch, "after-eviction", false)
	if streams.Load() != 1 {
		t.Fatal("eviction duplicated observer streams", streams.Load())
	}
	// Detach again before generation loss: do not depend on automatic membership.
	if err := client.EvictEventStores(); err != nil {
		t.Fatal(err)
	}
	relay.cut()
	if _, err := watch.Recv(); !errors.Is(err, readmodels.ErrInterrupted) {
		t.Fatal("old watch did not terminate on generation loss", err)
	}
	var reconnected string
	select {
	case reconnected = <-connected:
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	after, err := old.WaitForRegistration(f.ctx)
	if err != nil || !after.IsSuccess() || after.Generation <= before.Generation {
		t.Fatal("explicit retained registration", before, after, err)
	}
	// The new generation resubscribes the reactor asynchronously. Wait until the
	// kernel's subscription targets the new connection, so a stale
	// previous-generation subscription cannot satisfy the observing check, and
	// then until it observes before appending (see the first wait above).
	awaitReactorConnection(t, f, old.Namespace(), "eviction", reconnected)
	awaitObserversObserving(t, f, old.Namespace(), append([]string{"eviction", string(model.Identifier())}, eventLogStatisticsObservers...)...)
	next, err := reader.Watch(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = next.Close() }()
	observe(old, next, "after-explicit-reconnect", true)
	if streams.Load() != 2 {
		t.Fatal("expected one observer stream per generation", streams.Load())
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	t.Logf("cache eviction: old watch delivered; facades distinct; reactor streams=2 across generations %d -> %d; explicit retained registration and rewatch delivered", before.Generation, after.Generation)
}

// awaitReactorHandled waits until the kernel has recorded the reactor's result
// for position. A handler signal only proves the handler ran: the client sends
// the result afterwards, and the kernel does not advance the observer for a
// result that a connection loss drops in flight.
func awaitReactorHandled(t *testing.T, f *kernelFixture, namespace chronicle.Namespace, id string, position uint64) {
	t.Helper()
	client := observation.NewObserversClient(f.conn)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		info, err := client.GetObserverInformation(f.ctx, &observation.GetObserverInformationRequest{EventStore: string(f.storeName), Namespace: string(namespace), EventSequenceId: "event-log", ObserverId: id})
		if err != nil {
			t.Fatalf("observer %s handled position: %v", id, err)
		}
		if last := info.GetLastHandledEventSequenceNumber(); last != uint64(events.Unavailable) && last >= position {
			return
		}
		select {
		case <-f.ctx.Done():
			t.Fatalf("observer %s did not record handling position %d (last %v): %v", id, position, info, f.ctx.Err())
		case <-ticker.C:
		}
	}
}

// awaitReactorConnection waits until the kernel's reactor subscription targets
// exactly the given client connection, so a stale previous-generation
// subscription cannot satisfy the following observing-state check.
func awaitReactorConnection(t *testing.T, f *kernelFixture, namespace chronicle.Namespace, id, connectionID string) {
	t.Helper()
	if connectionID == "" {
		t.Fatal("reconnect heartbeat carried no connection id")
	}
	client := observation.NewObserversClient(f.conn)
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		connected, err := client.GetConnectedClientsForObserver(f.ctx, &observation.GetConnectedClientsForObserverRequest{EventStore: string(f.storeName), Namespace: string(namespace), ObserverId: id, EventSequenceId: "event-log"})
		if err != nil {
			t.Fatalf("observer %s connected clients: %v", id, err)
		}
		if items := connected.GetItems(); len(items) == 1 && items[0].GetConnectionId() == connectionID {
			return
		}
		select {
		case <-f.ctx.Done():
			t.Fatalf("observer %s not subscribed for connection %s (last %v): %v", id, connectionID, connected, f.ctx.Err())
		case <-ticker.C:
		}
	}
}
