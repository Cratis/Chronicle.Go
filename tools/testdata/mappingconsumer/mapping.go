// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package mappingconsumer

import (
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/readmodels"
)

type Renamed struct {
	Name, Other string
	Count       int
}
type View struct {
	Name  string
	Count int
}

type TaggedView struct {
	Name string `json:"Name"`
}
type ExcludedView struct {
	Name string `chronicle:"no-auto"`
}

type Nested struct{ Child View }

func Explicit() (projections.Declaration, error) {
	model, err := readmodels.Define[View]()
	if err != nil {
		return projections.Declaration{}, err
	}
	event, err := events.Define[Renamed]()
	if err != nil {
		return projections.Declaration{}, err
	}
	b := projections.NewBuilder("view", model)
	projections.From(b, event, func(from *projections.FromBuilder[View, Renamed]) {
		projections.Map(from, projections.Path[View, string]("Name"), projections.Path[Renamed, string](`Name`)) // want "^CHR0029:"
	})
	return b.Build()
}

func ExplicitMapAs() (projections.Declaration, error) {
	model, err := readmodels.Define[View]()
	if err != nil {
		return projections.Declaration{}, err
	}
	event, err := events.Define[Renamed]()
	if err != nil {
		return projections.Declaration{}, err
	}
	b := projections.NewBuilder("counts", model, projections.AutoMap())
	projections.From(b, event, func(from *projections.FromBuilder[View, Renamed]) {
		projections.MapAs(from, projections.Path[View, int]("Count"), projections.Path[Renamed, int]("Count")) // want "^CHR0029:"
	})
	return b.Build()
}

func Automatic() (projections.Declaration, error) {
	model, err := readmodels.Define[View]()
	if err != nil {
		return projections.Declaration{}, err
	}
	event, err := events.Define[Renamed]()
	if err != nil {
		return projections.Declaration{}, err
	}
	b := projections.NewBuilder("view", model)
	projections.From(b, event, nil)
	return b.Build()
}

func NotProvablyRedundant(path string, option projections.Option) {
	model, _ := readmodels.Define[View]()
	event, _ := events.Define[Renamed]()

	different := projections.NewBuilder("different", model)
	projections.From(different, event, func(from *projections.FromBuilder[View, Renamed]) {
		projections.Map(from, projections.Path[View, string]("Name"), projections.Path[Renamed, string]("Other"))
	})
	_, _ = different.Build()

	nonliteral := projections.NewBuilder("nonliteral", model)
	projections.From(nonliteral, event, func(from *projections.FromBuilder[View, Renamed]) {
		projections.Map(from, projections.Path[View, string](path), projections.Path[Renamed, string](path))
	})
	_, _ = nonliteral.Build()

	once := projections.NewBuilder("once", model)
	projections.From(once, event, func(from *projections.FromBuilder[View, Renamed]) {
		projections.MapOnce(from, projections.Path[View, string]("Name"), projections.Path[Renamed, string]("Name"))
	})
	_, _ = once.Build()

	disabled := projections.NewBuilder("disabled", model, projections.NoAutoMap())
	projections.From(disabled, event, func(from *projections.FromBuilder[View, Renamed]) {
		projections.Map(from, projections.Path[View, string]("Name"), projections.Path[Renamed, string]("Name"))
	})
	_, _ = disabled.Build()

	unknown := projections.NewBuilder("unknown", model, option)
	projections.From(unknown, event, func(from *projections.FromBuilder[View, Renamed]) {
		projections.Map(from, projections.Path[View, string]("Name"), projections.Path[Renamed, string]("Name"))
	})
	_, _ = unknown.Build()

	configured := projections.NewBuilder("configured", model)
	projections.From(configured, event, func(from *projections.FromBuilder[View, Renamed]) {
		projections.Map(from, projections.Path[View, string]("Name"), projections.Path[Renamed, string]("Name"))
	})
	configured.Configure(projections.NoAutoMap())
	_, _ = configured.Build()

	tagged, _ := readmodels.Define[TaggedView]()
	policy := projections.NewBuilder("policy", tagged)
	projections.From(policy, event, func(from *projections.FromBuilder[TaggedView, Renamed]) {
		projections.Map(from, projections.Path[TaggedView, string]("Name"), projections.Path[Renamed, string]("Name"))
	})
	_, _ = policy.Build()

	excludedModel, _ := readmodels.Define[ExcludedView]()
	excluded := projections.NewBuilder("excluded", excludedModel)
	projections.From(excluded, event, func(from *projections.FromBuilder[ExcludedView, Renamed]) {
		projections.Map(from, projections.Path[ExcludedView, string]("Name"), projections.Path[Renamed, string]("Name"))
	})
	_, _ = excluded.Build()

	wrongType := projections.NewBuilder("wrong-type", model)
	projections.From(wrongType, event, func(from *projections.FromBuilder[View, Renamed]) {
		projections.Map(from, projections.Path[View, int]("Name"), projections.Path[Renamed, int]("Name"))
	})
	_, _ = wrongType.Build()

	nestedModel, _ := readmodels.Define[Nested]()
	nestedEvent, _ := events.Define[Nested]()
	nested := projections.NewBuilder("nested", nestedModel)
	projections.From(nested, nestedEvent, func(from *projections.FromBuilder[Nested, Nested]) {
		projections.Map(from, projections.Path[Nested, string]("Child.Name"), projections.Path[Nested, string]("Child.Name"))
	})
	_, _ = nested.Build()
}
