// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package modelmappingsourceconsumer declares flat model-bound projections.
package modelmappingsourceconsumer

import (
	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/readmodels"
)

type Tagged struct {
	ID          string
	Name        string `json:"label"`
	Explicit    string `chronicle:"set(@change,from=Raw)"`
	ReaderNotes string `chronicle:"not-projected"`
	OptedOut    string `chronicle:"no-auto"`
	Unmapped    string `json:"missingName"`
}

type Changed struct {
	Label   string `json:"Label"`
	Raw     string
	Missing string `json:"otherName"`
}

type Unused struct {
	Missing string `json:"missingName"`
}

func TaggedSource() projections.Declaration {
	model, _ := readmodels.Define[Tagged]()
	change, _ := events.Define[Changed]()
	unused, _ := events.Define[Unused]()
	return projections.ModelBound(model, projections.BindEvent("change", change), projections.BindEvent("unused", unused)) // want "^CHR0024:.*Unmapped"
}

type Simple struct {
	Missing string `json:"missingName"`
}

func DirectSources(registry *chronicle.Registry) {
	model, _ := chronicle.RegisterReadModel[Simple](registry)
	changed, _ := chronicle.RegisterEvent[Changed](registry)
	other, _ := chronicle.RegisterEvent[Unused](registry)
	_ = projections.ModelBound(model, projections.FromEvent(changed)) // want "^CHR0024:.*Missing"
	_ = projections.ModelBound(model, projections.FromEvent(changed), projections.FromEvent(other))
	_ = projections.ModelBound(model, projections.FromEvent(other), projections.NoAutoMap()) // want "^CHR0024:.*Missing"
	_ = projections.ModelBound(model, projections.FromEvent(other), projections.NoAutoMap(), projections.AutoMap())
}

type Unresolved struct {
	Mapped  string `chronicle:"set(Unknown)"`
	Missing string
}

func Opaque(option projections.Option, external events.Type[Changed]) {
	model, _ := readmodels.Define[Simple]()
	changed, _ := events.Define[Changed]()
	unresolved, _ := readmodels.Define[Unresolved]()
	_ = projections.ModelBound(model, projections.FromEvent(changed), option)
	_ = projections.ModelBound(model, projections.FromEvent(external))
	_ = projections.ModelBound(unresolved, projections.FromEvent(changed))
}
