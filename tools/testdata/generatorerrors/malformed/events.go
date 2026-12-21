// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package malformed

//chronicle:unknown
type Unknown struct{}

//chronicle:event bogus=yes
type UnknownOption struct{}

//chronicle:event id=first id=second
type RepeatedOption struct{}

//chronicle:event id=
type EmptyOption struct{}
