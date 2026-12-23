// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cratis/chronicle.go/contracts/clients"
	contracts "github.com/cratis/chronicle.go/contracts/readmodels"
	"github.com/cratis/chronicle.go/readmodels"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestReadRetryAcrossGenerationLoss(t *testing.T) {
	unavailable := status.Error(codes.Unavailable, "read not ready")
	disconnected := errors.New("connection lost")
	terminal := status.Error(codes.PermissionDenied, "connection refused")
	for _, tc := range []struct {
		name             string
		drop, reconnect  error
		want             error
		reads            int
		minWait, maxWait time.Duration
	}{
		{name: "reconnect keeps failing", drop: disconnected, reconnect: errors.New("peer unreachable"), want: unavailable, reads: 1, minWait: 6500 * time.Millisecond, maxWait: 9750 * time.Millisecond},
		{name: "reconnect succeeds", drop: disconnected, reads: 2, minWait: 2 * time.Second, maxWait: 3 * time.Second},
		{name: "terminal connection error", drop: terminal, want: terminal, reads: 1, minWait: 800 * time.Millisecond, maxWait: 1200 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				registry, model := modelRegistry(t)
				var reads, handshakes int
				resume := make(chan struct{})
				client, streams := memoryLifecycleClient(t, func(ctx context.Context, method string) error {
					switch method {
					case clients.ConnectionService_CheckCompatibility_FullMethodName:
						handshakes++
						if handshakes > 1 {
							if tc.reconnect != nil {
								return tc.reconnect
							}
							select {
							case <-resume:
							case <-ctx.Done():
								return ctx.Err()
							}
						}
					case contracts.MaterializedReadModels_GetInstances_FullMethodName:
						reads++
						if reads == 1 {
							return unavailable
						}
					}
					return nil
				}, WithRegistry(registry))
				ctx := t.Context()
				store, err := client.EventStore(ctx, "store", WithStoreRegistrationMode(RegistrationAtDeployment))
				if err != nil {
					t.Fatal(err)
				}
				first := <-streams
				reader := readmodels.For(store.ReadModels(), model).Materialized()
				start := time.Now()
				done := make(chan error, 1)
				go func() {
					_, err := reader.GetInstances(ctx, nil)
					done <- err
				}()
				synctest.Wait() // The first RPC has returned Unavailable and the read is waiting.
				first.end <- tc.drop
				synctest.Wait()
				if tc.reconnect != nil {
					// A new read with no previous Unavailable still fails immediately.
					_, err := reader.GetInstances(ctx, nil)
					if !errors.Is(err, tc.drop) || time.Since(start) != 0 {
						t.Fatalf("first attempt during reconnect: elapsed = %v, error = %v", time.Since(start), err)
					}
				}
				if tc.want == nil {
					// Finish reconnect after the first retry (0.8–1.2 s), but
					// before the next one (2 s or later).
					time.Sleep(1300 * time.Millisecond)
					close(resume)
				}
				err = <-done
				elapsed := time.Since(start)
				synctest.Wait()
				if !errors.Is(err, tc.want) || status.Code(err) != status.Code(tc.want) || reads != tc.reads || elapsed < tc.minWait || elapsed > tc.maxWait {
					t.Fatalf("reads = %d, elapsed = %v, error = %v; want reads = %d, elapsed in [%v, %v], error = %v", reads, elapsed, err, tc.reads, tc.minWait, tc.maxWait, tc.want)
				}
				if tc.reconnect != nil && handshakes < 2 {
					t.Fatal("client did not attempt to reconnect")
				}
			})
		})
	}
}

func TestReadRetryStopsWhenClientStopsAdmission(t *testing.T) {
	for _, stop := range []struct {
		name string
		run  func(*Client, context.Context) error
	}{
		{name: "close", run: (*Client).CloseContext},
		{name: "shutdown", run: (*Client).Shutdown},
	} {
		t.Run(stop.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				registry, model := modelRegistry(t)
				unavailable := status.Error(codes.Unavailable, "read not ready")
				reads := 0
				client, _ := memoryLifecycleClient(t, func(_ context.Context, method string) error {
					if method == contracts.ReadModels_GetInstanceByKey_FullMethodName {
						reads++
						return unavailable
					}
					return nil
				}, WithRegistry(registry))
				ctx := t.Context()
				store, err := client.EventStore(ctx, "store", WithStoreRegistrationMode(RegistrationAtDeployment))
				if err != nil {
					t.Fatal(err)
				}
				reader := readmodels.For(store.ReadModels(), model)
				start := time.Now()
				done := make(chan error, 1)
				go func() {
					_, err := reader.Get(ctx, "person")
					done <- err
				}()
				synctest.Wait()
				select {
				case err := <-done:
					t.Fatalf("read completed before shutdown: %v", err)
				default:
				}
				if err := stop.run(client, ctx); err != nil {
					t.Fatal(err)
				}
				if err := <-done; !errors.Is(err, unavailable) || status.Code(err) != codes.Unavailable || reads != 1 || time.Since(start) != 0 {
					t.Fatalf("reads = %d, elapsed = %v, error = %v", reads, time.Since(start), err)
				}
			})
		})
	}
}
