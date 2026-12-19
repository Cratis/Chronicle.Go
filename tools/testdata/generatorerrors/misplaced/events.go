// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package misplaced

//chronicle:event
func NotAType() {}

//chronicle:event
type Generic[T any] struct{ Value T }

//chronicle:event
type Alias = struct{}

//chronicle:event
type Scalar string
