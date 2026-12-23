// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	contracts "github.com/cratis/chronicle.go/contracts/readmodels"
	"github.com/cratis/chronicle.go/readmodels"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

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
