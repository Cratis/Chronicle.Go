// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package projections

import "github.com/cratis/chronicle.go/declarations"

// hasProjectionDirective reports whether a tag declares more than type metadata. Indexes and
// protection classifications describe the value's type and apply wherever the type appears,
// including collection elements and map values, so they need no node boundary.
func hasProjectionDirective(tag string) bool {
	directives, err := declarations.Parse(declarations.V1, tag)
	if err != nil {
		return true // Validated earlier; retain fail-closed behavior.
	}
	for _, directive := range directives {
		switch directive.Name {
		case "index", "pii", "encrypted", "compliance-details":
		default:
			return true
		}
	}
	return false
}
