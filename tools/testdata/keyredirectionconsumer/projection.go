// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package keyredirectionconsumer

import (
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/readmodels"
)

type ContactChanged struct {
	Email  string `json:"email" chronicle:"pii"`
	Region string `json:"region"`
}

type Summary struct {
	Contact string `json:"contact"`
}

func Redirected() (projections.Declaration, error) {
	changed, _ := events.Define[ContactChanged]()
	model, _ := readmodels.Define[Summary]()
	builder := projections.NewBuilder("summary", model)
	projections.From(builder, changed, func(from *projections.FromBuilder[Summary, ContactChanged]) {
		projections.Map(from, projections.Path[Summary, string]("contact"), projections.Path[ContactChanged, string]("email"))
	}, projections.UsingKey(projections.Path[ContactChanged, string]("region"))) // want "CHR0043"
	return builder.Build()
}

func SourceKey() (projections.Declaration, error) {
	changed, _ := events.Define[ContactChanged]()
	model, _ := readmodels.Define[Summary]()
	builder := projections.NewBuilder("source", model)
	projections.From(builder, changed, func(from *projections.FromBuilder[Summary, ContactChanged]) {
		projections.Map(from, projections.Path[Summary, string]("contact"), projections.Path[ContactChanged, string]("email"))
	})
	return builder.Build()
}

func Ambiguous(option projections.FromOption) (projections.Declaration, error) {
	changed, _ := events.Define[ContactChanged]()
	model, _ := readmodels.Define[Summary]()
	builder := projections.NewBuilder("unknown", model)
	projections.From(builder, changed, func(from *projections.FromBuilder[Summary, ContactChanged]) {
		projections.Map(from, projections.Path[Summary, string]("contact"), projections.Path[ContactChanged, string]("email"))
	}, projections.UsingConstantKey("summary"), option)
	return builder.Build()
}

func PublicField() (projections.Declaration, error) {
	changed, _ := events.Define[ContactChanged]()
	model, _ := readmodels.Define[Summary]()
	builder := projections.NewBuilder("public", model)
	projections.From(builder, changed, func(from *projections.FromBuilder[Summary, ContactChanged]) {
		projections.Map(from, projections.Path[Summary, string]("contact"), projections.Path[ContactChanged, string]("region"))
	}, projections.UsingConstantKey("summary"))
	return builder.Build()
}
