// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package eventaliasconsumer

import (
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/readmodels"
)

type Renamed struct{ Title string }

type summary struct {
	Title string `chronicle:"set(@rename)"`
}

type byName struct {
	Title string `chronicle:"set(Renamed)"`
}

// Check the same model with a missing and a present binding. The catalog
// contains the event in both cases, but cannot fill in a missing @alias.
func CompilePair() (missing, bound error) {
	model, err := readmodels.Define[summary]()
	if err != nil {
		return err, err
	}
	event, err := events.Define[Renamed]()
	if err != nil {
		return err, err
	}
	catalog, err := events.NewCatalog(event.Descriptor())
	if err != nil {
		return err, err
	}
	bad := projections.ModelBound(model, projections.BindEvent("other", event)) // want "CHR0003:.*Title.*unbound event alias"
	const alias = "rename"
	good := projections.ModelBound(model, projections.BindEvent(alias, event))
	_, missing = projections.Compile(bad, catalog)
	_, bound = projections.Compile(good, catalog)
	return missing, bound
}

func unproven(alias string, options []projections.Option, event events.Type[Renamed]) {
	model, _ := readmodels.Define[summary]()
	_ = projections.ModelBound(model, projections.BindEvent(alias, event))
	_ = projections.ModelBound(model, options...)
	name, _ := readmodels.Define[byName]()
	_ = projections.ModelBound(name)
}
