// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen

import "fmt"

func (a *analysis) checkReducerModel(owners map[string]artifact, r artifact) {
	model, ok := a.artifacts[r.model]
	if !ok || model.kind != readModel {
		a.report(r.pos, "CHG006", "model must name a marked read model in the same package")
		return
	}
	if first, exists := owners[r.model]; exists {
		a.report(r.pos, "CHG006", fmt.Sprintf("model %s already has reducer %s at %s", r.model, first.name, a.pkg.Fset.PositionFor(first.pos, false)))
		return
	}
	owners[r.model] = r
}

func reducerRegistration(r artifact, registry, artifacts string) string {
	call := fmt.Sprintf("%s.RegisterReducer[%s, %s](%s, %s.%s, %s", sdkAlias, r.receiver, r.model, registry, artifacts, r.model, r.factory)
	if r.id != "" {
		call += fmt.Sprintf(", %s.WithID(%q)", reducersAlias, r.id)
	}
	if r.version != "" {
		call += fmt.Sprintf(", %s.WithVersion(%q)", reducersAlias, r.version)
	}
	return call + ")"
}
