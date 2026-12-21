// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package definitions

import (
	"context"

	"github.com/cratis/chronicle.go/constraints"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/projections"
	"github.com/cratis/chronicle.go/readmodels"
)

//chronicle:event generation=2
type AccountOpened struct{ Number string }

//chronicle:event-generation current=AccountOpened generation=1
type LegacyAccountOpened struct{ OldNumber string }

//chronicle:readmodel
type AccountView struct{ ID, Number string }

// Handles are supplied by the caller using the exact generated or manual registrations.
type Handles struct {
	Model    readmodels.Model[AccountView]
	Current  events.Type[AccountOpened]
	Previous events.Type[LegacyAccountOpened]
}

type Settings struct{ Handles }

func NewSettings(_ context.Context, handles Handles) (*Settings, error) {
	return &Settings{handles}, nil
}

//chronicle:projection id=accounts model=AccountView
func DefineProjection(_ context.Context, settings *Settings) (projections.Declaration, error) {
	return projections.ModelBound(settings.Model, projections.WithIdentifier("accounts"), projections.FromEvent(settings.Current)), nil
}

//chronicle:constraint names=account-number,account-opened
func DefineConstraints(_ context.Context, settings *Settings) ([]constraints.Definition, error) {
	event := settings.Current.Descriptor()
	unique, err := constraints.UniqueValues("account-number").On(event, "Number").Build()
	if err != nil {
		return nil, err
	}
	opened, err := constraints.UniqueEventTypes(event).WithName("account-opened").Build()
	return []constraints.Definition{unique, opened}, err
}

//chronicle:migration upgrade=AccountOpened previous=LegacyAccountOpened
func DefineMigration(_ context.Context, settings *Settings) (events.MigrationDeclaration, error) {
	return events.DefineMigration(settings.Current, settings.Previous, events.Migration[AccountOpened, LegacyAccountOpened]{
		Upcast: func(b *events.MigrationBuilder[AccountOpened, LegacyAccountOpened]) {
			b.RenamedFrom("Number", "OldNumber")
		},
		Downcast: func(b *events.MigrationBuilder[LegacyAccountOpened, AccountOpened]) {
			b.RenamedFrom("OldNumber", "Number")
		},
	})
}
