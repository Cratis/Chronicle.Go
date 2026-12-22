// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package vetmetadata

import "github.com/cratis/chronicle.go/events"

//chronicle:event
type ContactChanged struct {
	Source events.SourceID `chronicle:"pii"` // want "CHR0034"
}

//chronicle:readmodel
type ContactView struct {
	Subject string `json:"__subject"` // want "CHR0035"
}
