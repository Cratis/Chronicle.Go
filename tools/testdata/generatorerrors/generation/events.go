// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package generation

//chronicle:event generation=0
type Zero struct{}

//chronicle:event generation=4294967296
type Overflow struct{}

type NotMarked struct{}

//chronicle:event-generation current=NotMarked generation=1
type UnmarkedTarget struct{}

//chronicle:event-generation current=Missing generation=1
type MissingTarget struct{}

//chronicle:readmodel generation=0
type InvalidModel struct{}
