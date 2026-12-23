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
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	readAttempts   = 5
	readWaitBudget = 10 * time.Second
)

// retryRead is only for allowlisted, session-free unary reads. Each invocation
// acquires its own transport lease; no lease is held during backoff.
func retryRead[T any](ctx context.Context, conn grpc.ClientConnInterface, allowed bool, call func(...grpc.CallOption) (T, error)) (T, error) {
	if !allowed {
		return call()
	}
	return retryUnavailable(ctx, conn, rand.Float64, call)
}

func retryUnavailable[T any](ctx context.Context, conn grpc.ClientConnInterface, jitter func() float64, call func(...grpc.CallOption) (T, error)) (T, error) {
	backoff, remaining := time.Second, readWaitBudget
	var lastUnavailable error
	for attempt := 1; ; attempt++ {
		var trailer metadata.MD
		response, err := call(grpc.Trailer(&trailer))
		result, retry := readRetryOutcome(ctx, err, lastUnavailable)
		if attempt == readAttempts || !retry {
			return response, result
		}
		lastUnavailable = result
		base, factor := readBackoff(backoff, trailer, jitter())
		delay, fits := boundedReadDelay(ctx, base, remaining, factor)
		if !fits {
			return response, lastUnavailable
		}
		stopped := waitForReadRetry(ctx, conn, delay)
		if ctxErr := readRetryContextError(ctx); ctxErr != nil {
			return response, status.FromContextError(ctxErr).Err()
		}
		if stopped {
			return response, lastUnavailable
		}
		remaining -= delay
		backoff = min(backoff+backoff/2, readWaitBudget)
	}
}

func readRetryOutcome(ctx context.Context, err, lastUnavailable error) (error, bool) {
	if err == nil {
		return nil, false
	}
	if lastUnavailable != nil {
		if ctxErr := readRetryContextError(ctx); ctxErr != nil {
			return status.FromContextError(ctxErr).Err(), false
		}
	}
	if lastUnavailable != nil && errors.Is(err, faults.ErrClosed) {
		return lastUnavailable, false // Close can race with admission.
	}
	var beforeDispatch *faults.BeforeDispatch
	if !errors.As(err, &beforeDispatch) {
		return err, status.Code(err) == codes.Unavailable
	}
	if beforeDispatch.Reconnecting && lastUnavailable != nil {
		// A missed admission consumes an attempt, but produced no reply
		// or trailer to replace the last Unavailable or the normal backoff.
		return lastUnavailable, true
	}
	// Registration and credential failures are not read replies.
	return err, false
}

func boundedReadDelay(ctx context.Context, base, remaining time.Duration, factor float64) (time.Duration, bool) {
	if base > remaining {
		return 0, false
	}
	if deadline, bounded := ctx.Deadline(); bounded {
		left := time.Until(deadline)
		if base >= left {
			return 0, false
		}
		remaining = min(remaining, left)
	}
	return min(time.Duration(float64(base)*factor), remaining), true
}

func readBackoff(backoff time.Duration, trailer metadata.MD, jitter float64) (time.Duration, float64) {
	after := -time.Second
	for _, value := range trailer.Get("retry-after") {
		after = max(after, retryAfter(value))
	}
	if after >= 0 {
		return after, 1 + 0.2*jitter
	}
	return backoff, 0.8 + 0.4*jitter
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

func readRetryContextError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// A capped timer can fire at the deadline before the context's own timer.
	if deadline, bounded := ctx.Deadline(); bounded && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

func waitForReadRetry(ctx context.Context, conn grpc.ClientConnInterface, delay time.Duration) (stopped bool) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	for {
		changed, stopped := readRetryState(conn)
		if stopped {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-changed:
		case <-timer.C:
			_, stopped := readRetryState(conn)
			return stopped
		}
	}
}

func readRetryState(conn grpc.ClientConnInterface) (<-chan struct{}, bool) {
	switch conn := conn.(type) {
	case interface {
		ReadRetryState() (<-chan struct{}, bool)
	}:
		return conn.ReadRetryState()
	case *grpc.ClientConn:
		return nil, conn.GetState() == connectivity.Shutdown
	default:
		return nil, false
	}
}
