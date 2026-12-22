// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"
	"testing"

	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"github.com/cratis/chronicle.go/reactors"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/cratis/chronicle.go/reducers"
)

type observerReleaseRegistrationContext struct{}

func TestRuntimeHistoricalProtectedObserverRefusalLeavesStoreUsable(t *testing.T) {
	for _, kind := range []string{"reactor", "reducer"} {
		t.Run(kind, func(t *testing.T) {
			for _, tc := range []struct {
				name, version string
				option        ClientOption
				downgrade     bool
			}{
				{name: "old", version: "19.181.2"},
				{name: "unknown"},
				{name: "unchecked", version: "19.181.3", option: WithSkipCompatibilityCheck()},
				{name: "downgrade after publication", version: "19.181.3", downgrade: true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					assertRuntimeObserverReleaseRefusal(t, kind, tc.version, tc.option, tc.downgrade)
				})
			}
		})
	}
}

func assertRuntimeObserverReleaseRefusal(t *testing.T, kind, version string, option ClientOption, downgrade bool) {
	t.Helper()
	kernel := runtimeKernel()
	kernel.readFrom = generationReleaseRead
	entered := make(chan struct{}, 1)
	registry := generationReleaseRegistry(t)
	if _, err := RegisterEvent[lifecycleEvent](registry); err != nil {
		t.Fatal("could not declare unrelated append event")
	}
	options := []ClientOption{WithRegistry(registry), singleRegistrationAttempt()}
	if option != nil {
		options = append(options, option)
	}
	if downgrade {
		options = append(options, WithTokenSource(decisionTokenSource(func(ctx context.Context) (Token, error) {
			if ctx.Value(observerReleaseRegistrationContext{}) != nil {
				// Runtime publication already happened, but no definition or open was sent.
				entered <- struct{}{}
				<-ctx.Done()
				return Token{}, ctx.Err()
			}
			return Token{AccessToken: "test"}, nil
		})))
	}
	f := newReconnectFixture(t, kernel, version, options...)
	store, err := f.client.EventStore(f.ctx, "store")
	if err != nil {
		t.Fatal("initial store registration failed")
	}
	first := f.awaitConnected(t)
	register := historicalProtectedRuntimeAddition(t, kind, store)
	ctx := f.ctx
	if downgrade {
		ctx = context.WithValue(ctx, observerReleaseRegistrationContext{}, true)
	}
	result := make(chan observerReleaseRegistration, 1)
	go func() { result <- register(ctx) }()
	wantDisposition := ErrNotPublished
	if downgrade {
		awaitSignal(t, f.ctx, entered)
		f.reconnectTo(t, "19.181.2", first.Generation)
		wantDisposition = ErrUnsupported
	}
	refused := receiveOpening(t, f.ctx, result)
	if refused.published || !errors.Is(refused.err, ErrUnsupported) {
		t.Error("expected an unpublished refusal")
	} else if !errors.Is(refused.wait(f.ctx), wantDisposition) {
		t.Error("unexpected registration receipt disposition")
	}
	if _, err := store.EventLog().Append(f.ctx, "source", lifecycleEvent{}, eventsequences.WithScope(eventsequences.Scope{Expectation: eventsequences.NoCheck()})); err != nil {
		t.Error("append failed after observer refusal")
	}
	readGenerationReleaseEvent(t, f.ctx, store)
}

type observerReleaseRegistration struct {
	published bool
	wait      func(context.Context) error
	err       error
}

func historicalProtectedRuntimeAddition(t *testing.T, kind string, store *EventStore) func(context.Context) observerReleaseRegistration {
	t.Helper()
	if kind == "reactor" {
		declaration, err := reactors.DefineHandler("historical", func(context.Context, generationReleasePrevious) error { return nil })
		if err != nil {
			t.Fatal("could not declare historical reactor")
		}
		return func(ctx context.Context) observerReleaseRegistration {
			result, err := store.RegisterReactor(ctx, declaration)
			return observerReleaseRegistration{published: result.Published, wait: result.Wait, err: err}
		}
	}
	model, err := readmodels.Define[runtimeReducedModel]()
	if err != nil {
		t.Fatal("could not declare model")
	}
	declaration, err := reducers.DefineHandlers(model, "historical", []reducers.Handler{
		reducers.On(func(_ context.Context, _ generationReleasePrevious, current *runtimeReducedModel, _ events.Context) (*runtimeReducedModel, error) {
			return current, nil
		}),
	})
	if err != nil {
		t.Fatal("could not declare historical reducer")
	}
	return func(ctx context.Context) observerReleaseRegistration {
		result, err := store.RegisterReducer(ctx, declaration)
		return observerReleaseRegistration{published: result.Published, wait: result.Wait, err: err}
	}
}
