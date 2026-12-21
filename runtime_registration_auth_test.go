// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/cratis/chronicle.go/constraints"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRuntimeUnauthenticatedInvalidatesOnce(t *testing.T) {
	for _, waiters := range []string{"abandoned", "shared"} {
		t.Run(waiters, func(t *testing.T) {
			kernel := runtimeKernel()
			entered, release := pauseRuntimeConstraint(kernel, codes.Unauthenticated)
			source := &invalidatingSource{}
			registry := NewRegistry()
			event := constraintEvent[EmailReserved](t, registry, "EmailReserved")
			addConstraint(t, registry, constraints.UniqueValues("startup").On(event, "tenant"))
			client, ctx := supervisionClient(t, kernel, WithRegistry(registry), singleRegistrationAttempt(), WithTokenSource(source))
			store, err := client.EventStore(ctx, "store")
			if err != nil {
				t.Fatal(err)
			}
			if err := client.Ready(ctx); err != nil {
				t.Fatal(err)
			}
			attempt, cancel := context.WithCancel(ctx)
			defer cancel()
			first := addConstraintAsync(attempt, store, runtimeEmailConstraint(t, "paused", event))
			awaitSignal(t, ctx, entered)
			client.mu.Lock()
			g := client.current
			client.mu.Unlock()
			if waiters == "abandoned" {
				cancel()
				if err := receiveOpening(t, ctx, first).err; !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
				release()
				joined := make(chan struct{})
				go func() { g.registrationWork.Wait(); close(joined) }()
				awaitSignal(t, ctx, joined)
			} else {
				joinRuntimeConstraintStage(t, ctx, store, g, first, release)
			}
			if n := source.invalidations.Load(); n != 1 {
				t.Fatalf("token invalidations = %d, want 1", n)
			}
		})
	}
}

// Observe the second waiter reaching the stage barrier's wait select, so that
// the rejected reply cannot race ahead and start a second RPC.
func joinRuntimeConstraintStage(t *testing.T, ctx context.Context, store *EventStore, g *generation, first <-chan constraintAdditionResult, release func()) {
	t.Helper()
	root := store.definitionRoot()
	key := definitionStageKey(store.name, root.constraintRevision, "constraints", false)
	stage := runtimeStage{name: "constraints", kind: runtimeConstraintKind}
	joined := &constraintWaitContext{Context: ctx, waiting: make(chan struct{})}
	second := make(chan error, 1)
	go func() {
		second <- store.definitionStageWithKey(joined, g, root, stage, key, func(ctx context.Context) error {
			return store.registerConstraints(ctx, g, root)
		})
	}()
	awaitSignal(t, ctx, joined.waiting)
	release()
	for _, err := range []error{receiveOpening(t, ctx, first).err, receiveOpening(t, ctx, second)} {
		if status.Code(err) != codes.Unauthenticated {
			t.Fatal(err)
		}
	}
}

type constraintWaitContext struct {
	context.Context
	once    sync.Once
	waiting chan struct{}
}

func (ctx *constraintWaitContext) Done() <-chan struct{} {
	ctx.once.Do(func() { close(ctx.waiting) })
	return ctx.Context.Done()
}
