// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package consumer

import (
	"context"

	"github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/reactors"
	v1 "go.mongodb.org/mongo-driver/mongo"
	v2 "go.mongodb.org/mongo-driver/v2/mongo"
)

type reactor struct{}
type changed struct{}
type collection = v2.Collection
type localCollection v1.Collection

func newReactor(_ *v1.Collection, _ *collection, _ *localCollection) *reactor { // want "CHR0032" "CHR0032"
	return &reactor{}
}

func (*reactor) Handle(_ context.Context, _ changed, _ *v2.Collection) error { // want "CHR0032"
	return nil
}

func (*reactor) Unselected(_ changed, _ *v2.Collection) error { return nil }

func unusedFactory(_ *v1.Collection) *reactor { return &reactor{} }

func register(registry *chronicle.Registry, factory func(*v1.Collection) *reactor) {
	_ = chronicle.RegisterReactor[*reactor](registry, newReactor, reactors.Replay("Handle"))
	_, _ = reactors.Define[*reactor](newReactor)
	_, _ = reactors.Define[*reactor](factory)
	_ = chronicle.RegisterReactor[*reactor](arguments(registry))
}

func arguments(registry *chronicle.Registry) (*chronicle.Registry, any) { return registry, newReactor }
