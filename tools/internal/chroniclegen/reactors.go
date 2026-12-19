// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen

import "fmt"

func reactorRegistration(r artifact, registry string) string {
	call := fmt.Sprintf("%s.RegisterReactor[%s](%s, %s", sdkAlias, r.receiver, registry, r.factory)
	if r.id != "" {
		call += fmt.Sprintf(", %s.WithID(%q)", reactorsAlias, r.id)
	}
	return call + ")"
}
