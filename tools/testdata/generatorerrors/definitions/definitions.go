// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package definitions

import (
	"context"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/constraints"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/projections"
)

type Settings struct{}

func NewSettings() *Settings { return &Settings{} }

//chronicle:projection id=wrong model=Missing
func WrongModel(context.Context, *Settings) (projections.Declaration, error) {
	return projections.Declaration{}, nil
}

//chronicle:migration upgrade=Missing previous=AlsoMissing
func WrongEndpoints(context.Context, *Settings) (events.MigrationDeclaration, error) {
	return events.MigrationDeclaration{}, nil
}

//chronicle:constraint names=a,,b
func EmptyName(context.Context, *Settings) ([]constraints.Definition, error) { return nil, nil }

//chronicle:constraint names=wrong-return
func WrongSignature(context.Context, *Settings) (constraints.Definition, error) {
	return constraints.Definition{}, nil
}

//chronicle:constraint names=wrong-factory
func WrongFactory(context.Context, Settings) ([]constraints.Definition, error) { return nil, nil }

//chronicle:constraint names=method
func (*Settings) Method(context.Context, *Settings) ([]constraints.Definition, error) {
	return nil, nil
}

//chronicle:constraint names=manual
func Manual(context.Context, *Settings) ([]constraints.Definition, error) { return nil, nil }

func register(registry *chronicle.Registry) error {
	return chronicle.RegisterConstraintFactory(registry, []string{"manual"}, NewSettings, Manual)
}
