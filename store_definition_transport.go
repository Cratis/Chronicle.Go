// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"

	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/internal/kernelcapability"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

type definitionTransport struct {
	*generationTransport
	store       *EventStore
	root        *definitionRoot
	destructive bool
	constraint  bool
}

func (s *EventStore) definitionTransport(g *generation, root *definitionRoot, destructive bool) *definitionTransport {
	return &definitionTransport{generationTransport: g.transport, store: s, root: root, destructive: destructive}
}

func (t *definitionTransport) Invoke(ctx context.Context, method string, args, reply any, options ...grpc.CallOption) error {
	ctx, err := authorizeRegistrationDispatch(ctx, t.generation.tokens)
	if err != nil {
		return &faults.BeforeDispatch{Cause: err}
	}
	// Authoritative kernel-fix check, as in generationTransport.Invoke: this
	// transport is pinned to one generation, so definitions that tracked a need
	// (see nestedProtectionAdmission) are never sent to a kernel without the fix.
	if err = kernelcapability.Check(ctx, t.generation.capabilities); err != nil {
		return &faults.BeforeDispatch{Cause: err}
	}
	c, d, g := t.store.client, t.store.definitions, t.generation
	for {
		c.mu.Lock()
		switch {
		case c.closed:
			err = ErrClosed
		case ctx.Err() != nil:
			err = ctx.Err()
		case g.ctx.Err() != nil:
			err = g.ctx.Err()
		case t.superseded(d.root):
			err = errDefinitionSuperseded
		}
		if err != nil {
			c.mu.Unlock()
			return &faults.BeforeDispatch{Cause: err}
		}
		if t.destructive && d.flight {
			changed := d.changed
			c.mu.Unlock()
			select {
			case <-ctx.Done():
				return &faults.BeforeDispatch{Cause: ctx.Err()}
			case <-g.ctx.Done():
				return &faults.BeforeDispatch{Cause: g.ctx.Err()}
			case <-changed:
				continue
			}
		}
		if t.destructive {
			d.flight = true
		}
		// Close races admission, not the physical invocation after admission.
		g.work.Add(1)
		c.work.Add(1)
		c.mu.Unlock()
		break
	}
	err = func() error {
		defer g.work.Done()
		defer c.work.Done()
		known := false
		if t.destructive {
			defer func() {
				// A panic has no acknowledged disposition. Latch uncertainty and
				// release the flight atomically before propagating it unchanged.
				c.mu.Lock()
				if !known {
					d.destructiveUnknown = true
				}
				d.flight = false
				d.notifyLocked()
				c.mu.Unlock()
			}()
		}
		rawErr := g.raw.Invoke(ctx, method, args, reply, t.options(options)...)
		// Validate the raw acknowledgement while the destructive flight is held,
		// before context joining or token invalidation can obscure its disposition.
		if rawErr == nil && !t.constraint {
			ack, ok := reply.(*emptypb.Empty)
			if !ok || ack == nil || len(ack.ProtoReflect().GetUnknown()) != 0 {
				rawErr = ErrProtocol
			}
		}
		if t.destructive {
			var before *faults.BeforeDispatch
			known = rawErr == nil || status.Code(rawErr) == codes.InvalidArgument || errors.As(rawErr, &before)
		}
		return rawErr
	}()
	return t.dispatchOutcome(ctx, err)
}

func (t *definitionTransport) dispatchOutcome(ctx context.Context, err error) error {
	// Invalidate on completion of the RPC, even if every waiter left.
	invalidateRejectedToken(t.generation.tokens, err)
	if ctx.Value(runtimeAuthorizedKey{}) != nil && t.knownRefusal(err) {
		return &confirmedRuntimeRefusal{err}
	}
	if err != nil && ctx.Err() != nil {
		return errors.Join(err, ctx.Err())
	}
	return err
}

func (t *definitionTransport) knownRefusal(err error) bool {
	// The cumulative fence recognizes only InvalidArgument as a remote refusal.
	if t.destructive && status.Code(err) != codes.InvalidArgument {
		return false
	}
	return permanentRegistrationRefusal(err)
}

func (t *definitionTransport) superseded(current *definitionRoot) bool {
	if t.constraint {
		return t.root.revision < current.constraintRollback
	}
	return current.definitionRevision != t.root.definitionRevision || t.root.revision < current.reducerRollback
}
