// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package collisionconsumer declares fluent projections for the AutoMap collision check.
package collisionconsumer

import (
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/readmodels"
)

type View struct {
	Name string `json:"Name"`
	Hits int
}

type FencedView struct {
	Name string `json:"Name" chronicle:"no-auto"`
}

type Created struct {
	Original string
	Name     string
}

type Updated struct {
	NewName string `json:"name"`
}

type Unrelated struct{ Label string }

func Collision() (projections.Declaration, error) {
	model, err := readmodels.Define[View]()
	if err != nil {
		return projections.Declaration{}, err
	}
	created, err := events.Define[Created]()
	if err != nil {
		return projections.Declaration{}, err
	}
	updated, err := events.Define[Updated]()
	if err != nil {
		return projections.Declaration{}, err
	}
	b := projections.NewBuilder("view", model)
	projections.From(b, created, func(from *projections.FromBuilder[View, Created]) {
		projections.Map(from, projections.Path[View, string]("Name"), projections.Path[Created, string]("Original")) // want "^CHR0025:.*Updated.*Name"
	})
	projections.From(b, updated, nil)
	return b.Build()
}

func Fenced() (projections.Declaration, error) {
	model, _ := readmodels.Define[FencedView]()
	created, _ := events.Define[Created]()
	updated, _ := events.Define[Updated]()
	b := projections.NewBuilder("fenced", model)
	projections.From(b, updated, nil)
	projections.From(b, created, func(from *projections.FromBuilder[FencedView, Created]) {
		projections.Map(from, projections.Path[FencedView, string]("Name"), projections.Path[Created, string]("Original"))
	})
	return b.Build()
}

func Abstain(option projections.Option, callback func(*projections.FromBuilder[View, Updated])) {
	model, _ := readmodels.Define[View]()
	created, _ := events.Define[Created]()
	updated, _ := events.Define[Updated]()
	unrelated, _ := events.Define[Unrelated]()

	sameEvent := projections.NewBuilder("same-event", model)
	projections.From(sameEvent, created, func(from *projections.FromBuilder[View, Created]) {
		projections.Map(from, projections.Path[View, string]("Name"), projections.Path[Created, string]("Original"))
	})
	_, _ = sameEvent.Build()

	noMatch := projections.NewBuilder("no-match", model)
	projections.From(noMatch, created, func(from *projections.FromBuilder[View, Created]) {
		projections.Map(from, projections.Path[View, string]("Name"), projections.Path[Created, string]("Original"))
	})
	projections.From(noMatch, unrelated, nil)
	_, _ = noMatch.Build()

	disabled := projections.NewBuilder("disabled", model, projections.NoAutoMap())
	projections.From(disabled, created, func(from *projections.FromBuilder[View, Created]) {
		projections.Map(from, projections.Path[View, string]("Name"), projections.Path[Created, string]("Original"))
	})
	projections.From(disabled, updated, nil)
	_, _ = disabled.Build()

	aggregate := projections.NewBuilder("aggregate", model)
	projections.From(aggregate, created, func(from *projections.FromBuilder[View, Created]) {
		projections.Map(from, projections.Path[View, string]("Name"), projections.Path[Created, string]("Original"))
	})
	projections.From(aggregate, updated, func(from *projections.FromBuilder[View, Updated]) {
		projections.Increment(from, projections.Path[View, int]("Hits"))
	})
	_, _ = aggregate.Build()

	unknown := projections.NewBuilder("unknown", model, option)
	projections.From(unknown, created, func(from *projections.FromBuilder[View, Created]) {
		projections.Map(from, projections.Path[View, string]("Name"), projections.Path[Created, string]("Original"))
	})
	projections.From(unknown, updated, nil)
	_, _ = unknown.Build()

	indirect := projections.NewBuilder("indirect", model)
	projections.From(indirect, created, func(from *projections.FromBuilder[View, Created]) {
		projections.Map(from, projections.Path[View, string]("Name"), projections.Path[Created, string]("Original"))
	})
	projections.From(indirect, updated, callback)
	_, _ = indirect.Build()
}
