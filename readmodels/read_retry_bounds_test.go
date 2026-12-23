// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package readmodels

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cratis/chronicle.go/internal/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestReadRetryCapsJitterWithoutRefusingBaseWait(t *testing.T) {
	for _, tc := range []struct {
		name     string
		deadline time.Duration
		elapsed  time.Duration
		attempts int
	}{
		{name: "wait budget", elapsed: 10 * time.Second, attempts: 2},
		{name: "caller deadline", deadline: 9500 * time.Millisecond, elapsed: 9500 * time.Millisecond, attempts: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				if tc.deadline > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, tc.deadline)
					defer cancel()
				}
				start := time.Now()
				attempts := 0
				value, err := retryUnavailable(ctx, nil, func() float64 { return 0.99 }, func(opts ...grpc.CallOption) (int, error) {
					attempts++
					if attempts == 1 {
						*opts[0].(grpc.TrailerCallOption).TrailerAddr = metadata.Pairs("retry-after", "9")
						return 0, status.Error(codes.Unavailable, "read not ready")
					}
					return 1, nil
				})
				if attempts != tc.attempts || time.Since(start) != tc.elapsed {
					t.Fatalf("attempts = %d, elapsed = %v, error = %v", attempts, time.Since(start), err)
				}
				if tc.deadline == 0 && (value != 1 || err != nil) {
					t.Fatalf("value = %d, error = %v", value, err)
				}
				if tc.deadline > 0 && (status.Code(err) != codes.DeadlineExceeded || !errors.Is(wire.RPCError(err), context.DeadlineExceeded)) {
					t.Fatalf("error = %v, want caller deadline exceeded", err)
				}
			})
		})
	}
}
