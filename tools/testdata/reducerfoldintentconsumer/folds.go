// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package reducerfoldintentconsumer

import (
	"context"

	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/cratis/chronicle.go/reducers"
)

type Changed struct{ Title string }
type Model struct{ Title string }

type undiscovered struct{}

func (undiscovered) fold(event Changed, _ *Model) *Model { return &Model{event.Title} }

type discovered struct{ undiscovered }

func (r discovered) Fold(event Changed, model *Model) *Model { return r.fold(event, model) }

func CompilePair() (missing error, refs []events.TypeRef, setup error) {
	model, err := readmodels.Define[Model]()
	if err != nil {
		return nil, nil, err
	}
	bad, err := reducers.Define[undiscovered](model, nil) // want "CHR0065:"
	if err != nil {
		return nil, nil, err
	}
	good, err := reducers.Define[discovered](model, nil)
	if err != nil {
		return nil, nil, err
	}
	event, err := events.Define[Changed]()
	if err != nil {
		return nil, nil, err
	}
	catalog, err := events.NewCatalog(event.Descriptor())
	if err != nil {
		return nil, nil, err
	}
	models, err := readmodels.NewCatalog(model.Descriptor())
	if err != nil {
		return nil, nil, err
	}
	_, missing = reducers.Compile(bad, catalog, models, nil)
	plan, err := reducers.Compile(good, catalog, models, nil)
	if err != nil {
		return missing, nil, err
	}
	return missing, plan.EventTypes(), nil
}

func explicitHandler(model readmodels.Model[Model]) (reducers.Declaration, error) {
	return reducers.Define[undiscovered](model, nil, reducers.WithHandler(reducers.On(
		func(_ context.Context, event Changed, model *Model, _ events.Context) (*Model, error) {
			return undiscovered{}.fold(event, model), nil
		},
	)))
}
