// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package childcollectionconsumer declares collections on fluent children.
package childcollectionconsumer

import (
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/readmodels"
)

type Order struct {
	Lines []Line `json:"lines"`
}

type Line struct {
	ID          string
	Notes       []string
	Scores      [2]int
	Labels      []string `json:"labels"`
	ReaderNotes []string `chronicle:"not-projected"`
	Unmapped    []string `chronicle:"no-auto"`
	Description string
}

type Added struct {
	Aliases     []string
	Scores      [2]int
	Categories  []string `json:"Labels"`
	Description string
}

type Renamed struct{ Notes []string }

func Missing() (projections.Declaration, error) {
	model, err := readmodels.Define[Order]()
	if err != nil {
		return projections.Declaration{}, err
	}
	event, err := events.Define[Added]()
	if err != nil {
		return projections.Declaration{}, err
	}
	b := projections.NewBuilder("missing", model)
	projections.Children(b, projections.Path[Order, []Line]("lines"), func(child *projections.Builder[Line]) { // want "^CHR0030:.*Notes.*Added"
		projections.From(child, event, nil)
	})
	return b.Build()
}

func Explicit() (projections.Declaration, error) {
	model, err := readmodels.Define[Order]()
	if err != nil {
		return projections.Declaration{}, err
	}
	event, err := events.Define[Added]()
	if err != nil {
		return projections.Declaration{}, err
	}
	b := projections.NewBuilder("explicit", model)
	projections.Children(b, projections.Path[Order, []Line]("lines"), func(child *projections.Builder[Line]) {
		projections.From(child, event, func(from *projections.FromBuilder[Line, Added]) {
			projections.Map(from, projections.Path[Line, []string]("Notes"), projections.Path[Added, []string]("Aliases"))
		})
	})
	return b.Build()
}

func Abstain(unknown func(*projections.Builder[Line])) {
	model, _ := readmodels.Define[Order]()
	added, _ := events.Define[Added]()
	renamed, _ := events.Define[Renamed]()

	rootDisabled := projections.NewBuilder("root-disabled", model, projections.NoAutoMap())
	projections.Children(rootDisabled, projections.Path[Order, []Line]("lines"), func(child *projections.Builder[Line]) {
		projections.From(child, added, nil)
	})
	_, _ = rootDisabled.Build()

	childDisabled := projections.NewBuilder("child-disabled", model)
	projections.Children(childDisabled, projections.Path[Order, []Line]("lines"), func(child *projections.Builder[Line]) {
		child.Configure(projections.NoAutoMap())
		projections.From(child, added, nil)
	})
	_, _ = childDisabled.Build()

	multiple := projections.NewBuilder("multiple", model)
	projections.Children(multiple, projections.Path[Order, []Line]("lines"), func(child *projections.Builder[Line]) {
		projections.From(child, added, nil)
		projections.From(child, renamed, nil)
	})
	_, _ = multiple.Build()

	indirect := projections.NewBuilder("indirect", model)
	projections.Children(indirect, projections.Path[Order, []Line]("lines"), unknown)
	_, _ = indirect.Build()
}
