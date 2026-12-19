// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package constructors

//chronicle:readmodel
type A struct{}

//chronicle:reducer model=A
type Missing struct{}

//chronicle:readmodel
type B struct{}

//chronicle:reducer model=B
type Invalid struct{}

func NewInvalid() (*Invalid, bool) { return &Invalid{}, true }
