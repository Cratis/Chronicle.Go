// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package readmodels

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/cratis/chronicle.go/internal/faults"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	readAttempts   = 5
	readWaitBudget = 10 * time.Second
)

// retryRead is only for allowlisted, session-free unary reads. Each invocation
// acquires its own transport lease; no lease is held during backoff.
func retryRead[T any](ctx context.Context, allowed bool, call func(...grpc.CallOption) (T, error)) (T, error) {
	if !allowed {
		return call()
	}
	backoff, remaining := time.Second, readWaitBudget
	for attempt := 1; ; attempt++ {
		var trailer metadata.MD
		response, err := call(grpc.Trailer(&trailer))
		if attempt == readAttempts || !retryableReadFailure(err) {
			return response, err
		}
		delay := readRetryDelay(backoff, trailer)
		if delay > remaining || reachesDeadline(ctx, delay) {
			return response, err
		}
		if err := waitForReadRetry(ctx, delay); err != nil {
			return response, status.FromContextError(err).Err()
		}
		remaining -= delay
		backoff = min(backoff+backoff/2, readWaitBudget)
	}
}

func retryableReadFailure(err error) bool {
	// Registration and credential failures can carry a status too, but
	// are not responses to the read and must not retry those operations.
	var beforeDispatch *faults.BeforeDispatch
	return status.Code(err) == codes.Unavailable && !errors.As(err, &beforeDispatch)
}

func reachesDeadline(ctx context.Context, delay time.Duration) bool {
	deadline, bounded := ctx.Deadline()
	return bounded && delay >= time.Until(deadline)
}

func readRetryDelay(backoff time.Duration, trailer metadata.MD) time.Duration {
	after := -time.Second
	for _, value := range trailer.Get("retry-after") {
		after = max(after, retryAfter(value))
	}
	if after >= 0 {
		return after + time.Duration(float64(after)*0.2*rand.Float64())
	}
	return time.Duration(float64(backoff) * (0.8 + 0.4*rand.Float64()))
}

func retryAfter(value string) time.Duration {
	if value == "" {
		return -time.Second
	}
	var seconds time.Duration
	for _, digit := range value {
		if digit < '0' || digit > '9' {
			return -time.Second
		}
		// A valid but arbitrarily large delay must exceed the budget, not wrap
		// or fall back to a shorter wait. Keep validating the remaining digits.
		if seconds <= readWaitBudget/time.Second {
			seconds = seconds*10 + time.Duration(digit-'0')
		}
	}
	return seconds * time.Second
}

func waitForReadRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
	return ctx.Err()
}
