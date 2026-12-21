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

// dispositionLocked reads the receipt while holding Client.mu.
func (r *runtimeAddition) dispositionLocked() error {
	outcome := r.failureLocked()
	if outcome == nil {
		return nil
	}
	if batch, ok := outcome.Failure.(*ProjectionRegistrationNotAppliedError); ok {
		return batch
	}
	return &RegistrationError{Outcome: *outcome}
}

// failureLocked returns an independent copy of a failed receipt's outcome.
func (r *runtimeAddition) failureLocked() *RegistrationOutcome {
	if r.failure == nil {
		return nil
	}
	outcome := *r.failure
	outcome.Artifacts = slices.Clone(outcome.Artifacts)
	if batch, ok := outcome.Failure.(*ProjectionRegistrationNotAppliedError); ok {
		failure := *batch
		outcome.Failure = &failure
		outcome.Artifacts[0].Failure = &failure
	}
	return &outcome
}
