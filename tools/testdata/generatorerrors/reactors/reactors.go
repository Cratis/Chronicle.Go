// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package reactors

import sdk "github.com/cratis/chronicle.go"

//chronicle:reactor
type Missing struct{}

//chronicle:reactor
type Duplicate struct{}

func NewDuplicate() *Duplicate { return &Duplicate{} }

func register(registry *sdk.Registry) error {
	return sdk.RegisterReactor[*Duplicate](registry, NewDuplicate)
}

//chronicle:reactor generation=2
type BadOption struct{}
