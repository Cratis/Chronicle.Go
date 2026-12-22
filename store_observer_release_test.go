// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	contracts "github.com/cratis/chronicle.go/contracts/observation/reactors"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/reactors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type generationReleaseObserver struct{ handled *atomic.Int32 }

func (o generationReleaseObserver) Observe(value generationReleasePrevious, ec events.Context) error {
	if value.Value != "alternate" || ec.EventType.Generation != 1 || ec.AppendedGeneration != 2 {
		return errors.New("unexpected historical representation or metadata")
	}
	o.handled.Add(1)
	return nil
}

type generationReleaseReactorServer struct {
	contracts.UnimplementedReactorsServer
	generation uint32
	result     chan contracts.ObservationState
}

func (s *generationReleaseReactorServer) Observe(stream grpc.BidiStreamingServer[contracts.ReactorMessage, contracts.EventsToObserve]) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	input := &contracts.AppendedEvent{
		Context: &contracts.EventContext{
			EventType:          &contracts.EventType{Id: "generation-release", Generation: s.generation},
			AppendedGeneration: s.generation,
			EventSourceId:      "source",
			Occurred:           &contracts.SerializableDateTimeOffset{Value: "2026-01-01T00:00:00Z"},
		},
		Content:             `{"Value":"delivered"}`,
		GenerationalContent: map[int32]string{1: `{"Value":"alternate"}`, 2: `{"Value":"alternate"}`},
	}
	if err := stream.Send(&contracts.EventsToObserve{Partition: "source", Events: []*contracts.AppendedEvent{input}}); err != nil {
		return err
	}
	response, err := stream.Recv()
	if err != nil {
		return err
	}
	select {
	case s.result <- response.GetContent().GetValue1().GetState():
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}

func TestHistoricalProtectedObserverRequiresReleaseOnEachOpen(t *testing.T) {
	for _, tc := range []struct {
		name, version                               string
		option                                      ClientOption
		mode                                        events.GenerationDelivery
		ready, deliver, reconnect, failRegistration bool
	}{
		{name: "old", version: "19.181.2"},
		{name: "unknown"},
		{name: "skip compatibility", version: "19.181.3", option: WithSkipCompatibilityCheck()},
		{name: "fixed then downgraded", version: "19.181.3", ready: true, deliver: true, reconnect: true},
		{name: "pinned mismatch", version: "19.181.3", mode: events.Pinned, ready: true},
		{name: "failed registration on reconnect", version: "19.181.3", ready: true, deliver: true, reconnect: true, failRegistration: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var opened, constructed, handled atomic.Int32
			registry := generationReleaseRegistry(t)
			if err := RegisterReactor[generationReleaseObserver](registry, func() generationReleaseObserver {
				constructed.Add(1)
				return generationReleaseObserver{handled: &handled}
			}, reactors.WithGenerationDelivery(tc.mode)); err != nil {
				t.Fatal("could not declare historical observer")
			}
			f, server, refuseRegistration := generationReleaseObserverClient(t, registry, tc.version, 2, &opened, tc.option)
			before := generationReleaseDecodes.Load()
			_, err := f.client.EventStore(f.ctx, "store")
			if tc.ready != (err == nil) || (!tc.ready && !errors.Is(err, ErrUnsupported)) {
				t.Fatal("unexpected observer admission outcome")
			}
			var wantOpened, wantInvoked int32
			if tc.ready {
				wantOpened = 1
				want := contracts.ObservationState_Failed
				if tc.deliver {
					want, wantInvoked = contracts.ObservationState_Success, 1
				}
				if receiveOpening(t, f.ctx, server.result) != want {
					t.Fatal("unexpected delivery disposition")
				}
			}
			if tc.reconnect {
				first := f.awaitConnected(t)
				version, wantErr := "19.181.2", error(ErrUnsupported)
				if tc.failRegistration {
					refuseRegistration.Store(true)
					version, wantErr = tc.version, nil
				}
				f.reconnectTo(t, version, first.Generation)
				_, err = f.client.EventStore(f.ctx, "store")
				if err == nil || wantErr != nil && !errors.Is(err, wantErr) {
					t.Fatal("reconnect must refuse observer admission")
				}
			}
			if opened.Load() != wantOpened || constructed.Load() != wantInvoked || handled.Load() != wantInvoked || generationReleaseDecodes.Load()-before != wantInvoked {
				t.Fatalf("invocations (open, codec, constructor, handler): %d, %d, %d, %d", opened.Load(), generationReleaseDecodes.Load()-before, constructed.Load(), handled.Load())
			}
		})
	}
}

func TestCurrentProtectedObserverOpensOnOldKernelButRefusesAlternate(t *testing.T) {
	var opened, handled atomic.Int32
	registry := generationReleaseRegistry(t)
	if err := RegisterReactorHandler(registry, "current", func(context.Context, generationReleaseCurrent) error {
		handled.Add(1)
		return nil
	}); err != nil {
		t.Fatal("could not declare current observer")
	}
	f, server, _ := generationReleaseObserverClient(t, registry, "19.181.2", 1, &opened, nil)
	before := generationReleaseDecodes.Load()
	if _, err := f.client.EventStore(f.ctx, "store"); err != nil {
		t.Fatal("current observer should open on an old kernel")
	}
	if receiveOpening(t, f.ctx, server.result) != contracts.ObservationState_Failed || opened.Load() != 1 || handled.Load() != 0 || generationReleaseDecodes.Load() != before {
		t.Fatal("current observer must refuse the unverified alternate before decoding")
	}
}

func generationReleaseObserverClient(t *testing.T, registry *Registry, version string, delivery uint32, opened *atomic.Int32, option ClientOption) (*reconnectFixture, *generationReleaseReactorServer, *atomic.Bool) {
	t.Helper()
	server := &generationReleaseReactorServer{generation: delivery, result: make(chan contracts.ObservationState, 4)}
	refuse := &atomic.Bool{}
	kernel := &supervisedKernel{reactors: server, register: func(context.Context) error {
		if refuse.Load() {
			return status.Error(codes.PermissionDenied, "registration refused")
		}
		return nil
	}, streamInterceptor: func(ctx context.Context, desc *grpc.StreamDesc, conn *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		if method == contracts.Reactors_Observe_FullMethodName {
			opened.Add(1)
		}
		return streamer(ctx, desc, conn, method, opts...)
	}}
	options := []ClientOption{WithRegistry(registry)}
	if option != nil {
		options = append(options, option)
	}
	return newReconnectFixture(t, kernel, version, options...), server, refuse
}
