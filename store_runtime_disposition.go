// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"slices"
)

func (r *runtimeAddition) wait(ctx context.Context) error {
	if r == nil {
		return ErrNotPublished
	}
	c := r.client
	for {
		c.mu.Lock()
		select {
		case <-r.settled:
			c.mu.Unlock()
			return r.disposition()
		default:
		}
		closed, changed := c.closed, c.changed
		c.mu.Unlock()
		if closed {
			return ErrClosed
		}
		select {
		case <-r.settled:
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// disposition reads the immutable result after settled has been closed.
func (r *runtimeAddition) disposition() error {
	if r.refusal == nil {
		return nil
	}
	outcome := *r.refusal
	outcome.Artifacts = slices.Clone(outcome.Artifacts)
	return &RegistrationError{Outcome: outcome}
}
