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
		case <-r.ready:
			err := r.dispositionLocked()
			c.mu.Unlock()
			return err
		default:
		}
		closed, changed := c.closed, c.changed
		c.mu.Unlock()
		if closed {
			return ErrClosed
		}
		select {
		case <-r.ready:
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// dispositionLocked reads the latest result while holding Client.mu.
func (r *runtimeAddition) dispositionLocked() error {
	if r.unknown != nil {
		return &ProjectionRegistrationNotAppliedError{Reason: r.unknown.Reason}
	}
	if r.refusal == nil {
		return nil
	}
	outcome := *r.refusal
	outcome.Artifacts = slices.Clone(outcome.Artifacts)
	return &RegistrationError{Outcome: outcome}
}
