// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package manual

import sdk "github.com/cratis/chronicle.go"

//chronicle:event generation=2
type Example struct{}

//chronicle:event-generation current=Example generation=1
type Previous struct{}

type Alias = Example

func register(registry *sdk.Registry) error {
	current, err := sdk.RegisterEvent[Alias](registry)
	if err != nil {
		return err
	}
	_, err = sdk.RegisterEventGeneration[Previous](registry, current, 1)
	return err
}
