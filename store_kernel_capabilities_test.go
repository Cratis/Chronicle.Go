// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/cratis/chronicle.go/compliance"
	"github.com/cratis/chronicle.go/contracts/clients"
	"github.com/cratis/chronicle.go/contracts/eventtypes"
	readmodelcontracts "github.com/cratis/chronicle.go/contracts/readmodels"
	"github.com/cratis/chronicle.go/contracts/sequences"
	"github.com/cratis/chronicle.go/eventsequences"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/internal/kernelcapability"
	"github.com/cratis/chronicle.go/readmodels"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestKernelCapabilitiesAreRecordedFromVerifiedVersion(t *testing.T) {
	for _, tc := range []struct {
		name, version string
		skip          bool
		skipKeepAlive bool
		want          kernelcapability.Capabilities
	}{
		{"19.32.0", "19.32.0", false, false, kernelcapability.Capabilities{}},
		{"19.32.1", "19.32.1", false, false, kernelcapability.Capabilities{MixedAllReplay: true}},
		{"19.32.2", "19.32.2", false, false, kernelcapability.Capabilities{MixedAllReplay: true, ProtectedRelease: true}},
		{"development", "19.32.3-development", false, false, kernelcapability.Capabilities{MixedAllReplay: true, ProtectedRelease: true}},
		{"unknown", "test-kernel", false, false, kernelcapability.Capabilities{}},
		{"skipped verification", "19.32.3", true, false, kernelcapability.Capabilities{}},
		{"protected watch", "19.182.0", false, false, kernelcapability.FromVersion("19.182.0")},
		// Without keep-alive a reconnect cannot be tied to the verified kernel.
		{"protected watch without keep-alive", "19.182.0", false, true, withoutProtectedWatch(kernelcapability.FromVersion("19.182.0"))},
		{"malformed version", "19.182.1-", false, false, kernelcapability.Capabilities{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var options []ClientOption
			if tc.skip {
				options = append(options, WithSkipCompatibilityCheck())
			}
			if tc.skipKeepAlive {
				options = append(options, WithSkipKeepAlive())
			}
			client, ctx := supervisionClient(t, &supervisedKernel{}, options...)
			var conn grpc.ClientConnInterface = &decisionProfileConn{ClientConnInterface: client.config.borrowed, version: tc.version, protocol: "19.32.3"}
			if tc.skipKeepAlive {
				conn = readinessProbeConn{conn}
			}
			client.config.borrowed = conn
			store, err := client.EventStore(ctx, "store")
			if err != nil {
				t.Fatal(err)
			}
			got, err := (&clientTransport{client: client, store: store}).KernelCapabilities(ctx)
			if err != nil || got != tc.want {
				t.Fatalf("capabilities = %+v, %v; want %+v", got, err, tc.want)
			}
		})
	}
}

func TestIdempotencyCapabilityRequiresExplicitAdvertisement(t *testing.T) {
	for _, tc := range []struct {
		name       string
		advertised []string
		skip       bool
		want       bool
	}{
		{"advertised", []string{"future-capability", "idempotent-appends"}, false, true},
		{"high version alone", nil, false, false},
		{"compatibility not checked", []string{"idempotent-appends"}, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var options []ClientOption
			if tc.skip {
				options = append(options, WithSkipCompatibilityCheck())
			}
			client, ctx := supervisionClient(t, &supervisedKernel{}, options...)
			const version = "19.261.2-development"
			client.config.borrowed = advertisedCapabilitiesConn{
				ClientConnInterface: &decisionProfileConn{ClientConnInterface: client.config.borrowed, version: version, protocol: pinnedProtocol},
				advertise:           func() []string { return tc.advertised },
			}
			store, err := client.EventStore(ctx, "store")
			if err != nil {
				t.Fatal(err)
			}
			var want kernelcapability.Capabilities
			if !tc.skip {
				want = kernelcapability.FromVersion(version)
			}
			want.IdempotentAppends = tc.want
			got, err := (&clientTransport{client: client, store: store}).KernelCapabilities(ctx)
			if err != nil || got != want {
				t.Fatalf("capabilities = %+v, %v; want %+v", got, err, want)
			}
		})
	}
}

func TestKeyedAppendRechecksCapabilityOnReplacementGeneration(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	kernel := &supervisedKernel{streamInterceptor: gateReplacementConnect(entered, release)}
	releaseConnect := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseConnect)
	var client *Client
	var ctx context.Context
	var reconnect sync.Once
	client, ctx = supervisionClient(t, kernel, WithAppendOriginResolver(func(ctx context.Context) (eventsequences.Origin, bool, error) {
		// Origin resolution runs after the capability pre-check but before dispatch.
		reconnect.Do(func() {
			kernel.endStream <- status.Error(codes.Unavailable, "replace generation before dispatch")
			awaitSignal(t, ctx, entered)
			releaseConnect()
			if err := client.Ready(ctx); err != nil {
				t.Fatal(err)
			}
		})
		return eventsequences.Origin{}, false, nil
	}))
	var handshakes atomic.Int32
	var keyedWrites atomic.Int32
	client.config.borrowed = advertisedCapabilitiesConn{
		ClientConnInterface: client.config.borrowed,
		advertise: func() []string {
			if handshakes.Add(1) == 1 {
				return []string{"idempotent-appends"}
			}
			return nil
		},
		keyedWrites: &keyedWrites,
	}
	store, err := client.EventStore(ctx, "store")
	if err != nil {
		t.Fatal(err)
	}
	log := store.EventLog()
	scope := eventsequences.WithScope(eventsequences.Scope{Expectation: eventsequences.NoCheck()})
	_, err = log.Append(ctx, "source", lifecycleEvent{}, scope, eventsequences.WithIdempotencyKey("intent"))
	var unknown *eventsequences.OutcomeUnknownError
	if !errors.Is(err, faults.ErrUnsupported) || errors.As(err, &unknown) || handshakes.Load() != 2 || keyedWrites.Load() != 0 || kernel.appends.Load() != 0 {
		t.Fatalf("reconnected keyed append: err=%v, handshakes=%d, keyed writes=%d, unkeyed writes=%d", err, handshakes.Load(), keyedWrites.Load(), kernel.appends.Load())
	}
	// The same cached handle can still dispatch unkeyed appends.
	res, err := log.Append(ctx, "source", lifecycleEvent{}, scope)
	if err != nil || res.Disposition != eventsequences.Committed || kernel.appends.Load() != 1 {
		t.Fatalf("unkeyed append on replacement: %+v, %v", res, err)
	}
}

type advertisedCapabilitiesConn struct {
	grpc.ClientConnInterface
	advertise   func() []string
	keyedWrites *atomic.Int32
}

func (c advertisedCapabilitiesConn) Invoke(ctx context.Context, method string, args, reply any, options ...grpc.CallOption) error {
	if method == sequences.EventSequences_AppendOnce_FullMethodName && c.keyedWrites != nil {
		c.keyedWrites.Add(1)
	}
	if err := c.ClientConnInterface.Invoke(ctx, method, args, reply, options...); err != nil {
		return err
	}
	if response, ok := reply.(*clients.CompatibilityResponse); ok {
		response.Capabilities = c.advertise()
	}
	return nil
}

// readinessProbeConn answers the skipped-session readiness probe, which the
// supervised fixture kernel does not implement.
type readinessProbeConn struct{ grpc.ClientConnInterface }

func (c readinessProbeConn) Invoke(ctx context.Context, method string, args, reply any, options ...grpc.CallOption) error {
	if method == clients.ConnectionService_GetConnectedClients_FullMethodName {
		return nil
	}
	return c.ClientConnInterface.Invoke(ctx, method, args, reply, options...)
}

func withoutProtectedWatch(c kernelcapability.Capabilities) kernelcapability.Capabilities {
	c.ProtectedWatch = false
	return c
}

type nestedProtectionContact struct {
	Email string `chronicle:"pii"`
}
type nestedProtectionEvent struct {
	Contacts map[string]nestedProtectionContact
}
type nestedProtectionNames []string
type nestedProtectionModel struct {
	ID   string
	Rows []nestedProtectionNames
}

type countingReadModels struct {
	readmodelcontracts.UnimplementedReadModelsServer
	registrations *atomic.Int32
}

func (k countingReadModels) RegisterMany(context.Context, *readmodelcontracts.RegisterManyRequest) (*emptypb.Empty, error) {
	k.registrations.Add(1)
	return &emptypb.Empty{}, nil
}

// Registration is shared per generation and may run on whichever caller's
// context arrives first. A gated operation's tracked needs must not leak into it:
// otherwise an incapable kernel refuses, and caches as failed, every artifact.
func TestRegistrationIgnoresCallerTrackedNeeds(t *testing.T) {
	registry := NewRegistry()
	if _, err := RegisterEvent[capabilityRevised](registry); err != nil {
		t.Fatal(err)
	}
	if _, err := RegisterReadModel[capabilityClassifiedModel](registry, readmodels.WithObserver(readmodels.Projection, "classified")); err != nil {
		t.Fatal(err)
	}
	var eventTypeRPCs, modelRPCs atomic.Int32
	_, projections := readModelServers()
	kernel := &supervisedKernel{registerEventTypes: func(context.Context, *eventtypes.RegisterEventTypesRequest) error {
		eventTypeRPCs.Add(1)
		return nil
	}, readModels: countingReadModels{registrations: &modelRPCs}, projections: projections}
	client, ctx := supervisionClient(t, kernel, WithRegistry(registry))
	client.config.borrowed = &decisionProfileConn{ClientConnInterface: client.config.borrowed, version: "19.32.1", protocol: "19.32.3"}
	gated := kernelcapability.With(ctx, kernelcapability.NeedProtectedProjectionRead)
	store, err := client.EventStore(gated, "store")
	if err != nil {
		t.Fatal("registration inherited a caller's tracked need:", err)
	}
	if outcome, err := store.WaitForRegistration(gated); err != nil || !outcome.IsSuccess() || eventTypeRPCs.Load() == 0 || modelRPCs.Load() == 0 {
		t.Fatal("registration", outcome, err, eventTypeRPCs.Load(), modelRPCs.Load())
	}
}

// Definition registration sends through definitionTransport, which must enforce
// the needs tracked by admission against the generation it is pinned to.
func TestDefinitionTransportRefusesTrackedNeedBeforeDispatch(t *testing.T) {
	for _, destructive := range []bool{false, true} {
		var modelRPCs atomic.Int32
		client, ctx := supervisionClient(t, &supervisedKernel{readModels: countingReadModels{registrations: &modelRPCs}})
		client.config.borrowed = &decisionProfileConn{ClientConnInterface: client.config.borrowed, version: "19.32.1", protocol: "19.32.3"}
		store, err := client.EventStore(ctx, "store")
		if err != nil {
			t.Fatal(err)
		}
		client.mu.Lock()
		g := client.current
		client.mu.Unlock()
		baseline := modelRPCs.Load()
		tracked := kernelcapability.With(ctx, kernelcapability.NeedNestedCollectionProtection)
		_, err = readmodelcontracts.NewReadModelsClient(store.definitionTransport(g, store.definitionRoot(), destructive)).RegisterMany(tracked, &readmodelcontracts.RegisterManyRequest{EventStore: "store"})
		var before *faults.BeforeDispatch
		if !errors.As(err, &before) || !errors.Is(err, ErrUnsupported) || !strings.Contains(err.Error(), "requires Chronicle 19.32.2") {
			t.Fatalf("destructive=%v: tracked need was not refused before dispatch: %v", destructive, err)
		}
		if modelRPCs.Load() != baseline {
			t.Fatalf("destructive=%v: refused definition reached the kernel", destructive)
		}
	}
}

// Kernels before 19.32.2 skip metadata beneath maps and on collection-valued
// array elements (Chronicle#4551, #4552); registration refuses before any RPC.
func TestNestedProtectionRegistrationRequiresProtectedReleaseKernel(t *testing.T) {
	for _, tc := range []struct {
		name, version string
		model         bool
		admitted      bool
	}{
		{"event on 19.32.1", "19.32.1", false, false},
		{"model on 19.32.1", "19.32.1", true, false},
		{"event on unknown", "test-kernel", false, false},
		{"event on 19.32.2", "19.32.2", false, true},
		{"model on 19.32.2", "19.32.2", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registry := NewRegistry()
			if tc.model {
				if _, err := RegisterReadModel[nestedProtectionModel](registry, readmodels.WithProtection(compliance.For[nestedProtectionNames](compliance.Classification{PII: true}))); err != nil {
					t.Fatal(err)
				}
			} else if _, err := RegisterEvent[nestedProtectionEvent](registry); err != nil {
				t.Fatal(err)
			}
			var eventTypeRPCs, modelRPCs atomic.Int32
			kernel := &supervisedKernel{registerEventTypes: func(context.Context, *eventtypes.RegisterEventTypesRequest) error {
				eventTypeRPCs.Add(1)
				return nil
			}, readModels: countingReadModels{registrations: &modelRPCs}}
			client, ctx := supervisionClient(t, kernel, WithRegistry(registry))
			client.config.borrowed = &decisionProfileConn{ClientConnInterface: client.config.borrowed, version: tc.version, protocol: "19.32.3"}
			_, err := client.EventStore(ctx, "store")
			if tc.admitted {
				if err != nil || (tc.model && modelRPCs.Load() == 0) {
					t.Fatal(err, modelRPCs.Load())
				}
				return
			}
			if !errors.Is(err, ErrUnsupported) || !strings.Contains(err.Error(), "requires Chronicle 19.32.2") {
				t.Fatalf("nested protection registered on %s: %v", tc.version, err)
			}
			if (!tc.model && eventTypeRPCs.Load() != 0) || modelRPCs.Load() != 0 {
				t.Fatal("refused definitions reached the kernel")
			}
		})
	}
}
