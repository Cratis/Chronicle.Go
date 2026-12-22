// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package reducers

import (
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/eventprotection"
)

// RequiresGenerationRelease reports whether the plan subscribes to a historical
// generation of an identity with any protected generation.
func (p *Plan) RequiresGenerationRelease() bool { return p.requiresGenerationRelease }

func (p *Plan) validateGenerations(catalog *events.Catalog) error {
	for _, ref := range p.ordered {
		current, _ := catalog.LookupID(ref.ID)
		if ref == current.Ref() {
			continue
		}
		protected, err := eventprotection.IdentityProtected(catalog.Descriptors(), func(d events.Descriptor) bool { return d.Ref().ID == ref.ID })
		if err != nil {
			return p.declarationError("", p.descriptors[ref.ID].GoType(), err)
		}
		p.requiresGenerationRelease = p.requiresGenerationRelease || protected
	}
	return nil
}
