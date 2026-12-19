// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package ignoredconstructor

//chronicle:readmodel
type Model struct{}

//chronicle:reducer model=Model
//cratis:ignore-convention
type Reducer struct{}

func NewReducer() Reducer { return Reducer{} }
