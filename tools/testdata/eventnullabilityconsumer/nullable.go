// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package eventnullabilityconsumer

import (
	"github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/events"
)

type Registered struct {
	Comment *string `chronicle:" " json:"comment"` // want "CHR0012:"
}

type Defined struct {
	Count *bool // want "CHR0012:"
}

type ExplicitlyOptional struct {
	Comment *string `json:",omitempty"`
	Count   *int    `json:",omitzero"`
	Hidden  *string `json:"-"`
	private *int
	Value   int
}

type NotDeclared struct{ Comment *string }
type WithOptions struct{ Comment *string }
type ViaAlias = WithOptions
type SharedRegistry struct{ Comment *string }
type InvalidJSONOptions struct {
	Comment *string `json:",string"`
}

type Embedded struct {
	Defined
	Extra *string
}

type WithMethod struct{ Comment *string }

func (*WithMethod) marker() {}

type WithDeclaration struct {
	Owner *string `chronicle:" subject "`
	Note  *string
}

type MalformedDeclaration struct {
	Owner *string `chronicle:"subject("`
	Note  *string
}

type ConflictingJSONNames struct {
	Value *string `json:"overlap"`
	Other string  `json:"Overlap"`
}

func Register() (events.Type[Registered], error) {
	return chronicle.RegisterEvent[Registered](chronicle.NewRegistry())
}

func Define() (events.Type[Defined], error) { return events.Define[Defined]() }

func unproven(registry *chronicle.Registry) {
	_, _ = chronicle.RegisterEvent[SharedRegistry](registry)
	_, _ = events.Define[InvalidJSONOptions]()
	_, _ = events.Define[Defined]() // Repeated call: report the field only once.
	_, _ = events.Define[WithOptions](events.WithID("other"))
	_, _ = events.Define[ViaAlias]()
	_, _ = events.Define[Embedded]()
	_, _ = events.Define[ExplicitlyOptional]()
	_, _ = events.Define[WithMethod]()
	_, _ = events.Define[WithDeclaration]()
	_, _ = events.Define[MalformedDeclaration]()
	_, _ = events.Define[ConflictingJSONNames]()
}
