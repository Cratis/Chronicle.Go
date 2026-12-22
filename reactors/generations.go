// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package reactors

import (
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/eventprotection"
)

// RequiresGenerationRelease reports whether the plan subscribes to a historical
// generation of an identity with any protected generation.
func (p *Plan) RequiresGenerationRelease() bool { return p.requiresGenerationRelease }

func (pc *planCompiler) validateGenerations() error {
	for _, ref := range pc.plan.ordered {
		current, _ := pc.plan.catalog.LookupID(ref.ID)
		if ref == current.Ref() {
			continue
		}
		protected, err := eventprotection.IdentityProtected(pc.plan.catalog.Descriptors(), func(d events.Descriptor) bool { return d.Ref().ID == ref.ID })
		if err != nil {
			return pc.fail("", pc.plan.descriptors[ref.ID].GoType(), err)
		}
		pc.plan.requiresGenerationRelease = pc.plan.requiresGenerationRelease || protected
	}
	return nil
}
