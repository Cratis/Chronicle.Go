// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package serialization

import (
	"encoding/json"

	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/internal/jsonstructure"
)

// PropertyPathProtection reports whether a schema property, its ancestors, or
// any of its descendants carry protection. Names are individual JSON names,
// not a dotted path; only direct property declarations are addressable.
func PropertyPathProtection(schema string, names []string) (bool, error) {
	root, err := parsePropertyProtectionSchema([]byte(schema))
	if err != nil || len(names) == 0 {
		return false, faults.ErrInvalidConfiguration
	}
	inspect := protectionInspector{root: root}
	return inspect.propertyPath(names)
}

func parsePropertyProtectionSchema(data []byte) (map[string]any, error) {
	if jsonstructure.Validate(data) != nil {
		return nil, faults.ErrInvalidConfiguration
	}
	var root map[string]any
	if json.Unmarshal(data, &root) != nil || root == nil {
		return nil, faults.ErrInvalidConfiguration
	}
	return root, nil
}

func (i *protectionInspector) propertyPath(names []string) (bool, error) {
	current := i.root
	for _, name := range names {
		// Also inspect protection inherited through references/compositions,
		// but not sibling properties, which are not part of this value.
		if protected, _, err := i.walk(withoutRootProperties(current), map[string]bool{}, 0); err != nil || protected {
			return protected, err
		}
		properties, _ := current["properties"].(map[string]any)
		child, ok := properties[name].(map[string]any)
		if !ok {
			return false, faults.ErrInvalidConfiguration
		}
		current = child
	}
	protected, _, err := i.walk(current, map[string]bool{}, 0)
	return protected, err
}
