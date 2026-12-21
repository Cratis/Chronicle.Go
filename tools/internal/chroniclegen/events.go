// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen

import (
	"fmt"
	"go/token"
	"strconv"
)

func (a *analysis) generation(d directive, pos token.Pos) uint64 {
	generation := d.opts["generation"]
	if generation == "" && d.kind != historicalEvent {
		return 0
	}
	value, err := strconv.ParseUint(generation, 10, 32)
	if err != nil || value == 0 {
		a.report(pos, "CHG007", "generation must be a positive uint32")
	}
	return value
}

func (a *analysis) checkCurrentEvent(e artifact) {
	target, ok := a.artifacts[e.current]
	if !ok || target.kind != currentEvent {
		a.report(e.pos, "CHG007", "current must name a marked event in the same package")
	}
}

func eventRegistration(e artifact, registry, artifacts string) string {
	var call string
	if e.kind == historicalEvent {
		call = fmt.Sprintf("%s.RegisterEventGeneration[%s, %s](%s, %s.%s, %d", sdkAlias, e.name, e.current, registry, artifacts, e.current, e.generation)
	} else {
		call = fmt.Sprintf("%s.RegisterEvent[%s](%s", sdkAlias, e.name, registry)
		if e.generation != 0 {
			call += fmt.Sprintf(", %s.WithGeneration(%d)", eventsAlias, e.generation)
		}
	}
	if e.id != "" {
		call += fmt.Sprintf(", %s.WithID(%q)", eventsAlias, e.id)
	}
	return call + ")"
}
