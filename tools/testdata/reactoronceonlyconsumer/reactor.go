// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package reactoronceonlyconsumer

import (
	"context"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/eventsequences"
	"github.com/cratis/chronicle.go/reactors"
)

type Changed struct{ Count int }

type unrelated struct{}

func appendEvent(_ context.Context, event Changed) (eventsequences.Entry, error) {
	return eventsequences.Entry{Event: event}, nil
}

func customEffect(context.Context, Changed) (unrelated, error) { return unrelated{}, nil }

func Register(registry *chronicle.Registry, unknown reactors.Option, handlers []reactors.Handler) {
	_ = chronicle.RegisterReactorHandlers(registry, "reactor", []reactors.Handler{
		reactors.Returning(appendEvent), // want "CHR0022"
	})
	_, _ = reactors.DefineHandlers("no-replay", []reactors.Handler{reactors.Returning(appendEvent)}, reactors.OnceOnly())
	_, _ = reactors.DefineHandlers("handler-only", []reactors.Handler{reactors.Returning(appendEvent).OnceOnly()})
	_, _ = reactors.DefineHandlers("unknown-option", []reactors.Handler{reactors.Returning(appendEvent)}, unknown)
	_, _ = reactors.DefineHandlers("custom", []reactors.Handler{reactors.Returning(customEffect)})
	_, _ = reactors.DefineHandlers("indirect", handlers)
	_ = reactors.Returning(appendEvent)
	_ = chronicle.RegisterReactorHandlers(arguments(registry, handlers))
}

func arguments(registry *chronicle.Registry, handlers []reactors.Handler) (*chronicle.Registry, reactors.ID, []reactors.Handler) {
	return registry, "multi-value", handlers
}
