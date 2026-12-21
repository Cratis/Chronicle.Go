// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package automapconsumer

import (
	"fmt"

	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/projections"
	fluent "github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/readmodels"
)

type Renamed struct{ Name string }

type View struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

func Redundant(model readmodels.Model[View], event events.Type[Renamed]) {
	projections.NewBuilder("view", model, projections.AutoMap())                             // want "^CHR0028:"
	projections.ModelBound(model, projections.WithIdentifier("view"), projections.AutoMap()) // want "^CHR0028:"
	projections.ModelBound[View](model, projections.FromEvent(event), projections.AutoMap()) // want "^CHR0028:"
	projections.ModelBoundDescriptor(model.Descriptor(), projections.AutoMap())              // want "^CHR0028:"
}

func NotProvablyRedundant(model readmodels.Model[View], option projections.Option, options []projections.Option) {
	projections.NewBuilder("view", model, projections.NoAutoMap(), projections.AutoMap())
	projections.NewBuilder("view", model, projections.AutoMap(), projections.NoAutoMap())
	projections.NewBuilder("view", model, option, projections.AutoMap())
	projections.NewBuilder("view", model, configured(), projections.AutoMap())
	projections.ModelBound(model, options...)
	fluent.ModelBound(model, fluent.AutoMap())
	auto := projections.AutoMap()
	projections.ModelBound(model, auto)
}

func configured() projections.Option { return projections.NoAutoMap() }

// Hashes compiles the same fluent root without, with and against AutoMap.
func Hashes() (without, with, off [32]byte, err error) {
	event, err := events.Define[Renamed]()
	if err != nil {
		return without, with, off, fmt.Errorf("define event: %w", err)
	}
	model, err := readmodels.Define[View]()
	if err != nil {
		return without, with, off, fmt.Errorf("define model: %w", err)
	}
	catalog, err := events.NewCatalog(event.Descriptor())
	if err != nil {
		return without, with, off, fmt.Errorf("catalog: %w", err)
	}
	hash := func(options ...projections.Option) ([32]byte, error) {
		b := projections.NewBuilder("view", model, options...)
		projections.From(b, event, nil)
		declaration, err := b.Build()
		if err != nil {
			return [32]byte{}, err
		}
		definition, err := projections.Compile(declaration, catalog)
		if err != nil {
			return [32]byte{}, err
		}
		return definition.Hash()
	}
	if without, err = hash(); err != nil {
		return without, with, off, err
	}
	if with, err = hash(projections.AutoMap()); err != nil {
		return without, with, off, err
	}
	off, err = hash(projections.NoAutoMap())
	return without, with, off, err
}
