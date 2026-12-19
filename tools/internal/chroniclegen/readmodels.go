// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen

import "fmt"

func readModelRegistration(model artifact, registry string) string {
	call := fmt.Sprintf("%s.RegisterReadModel[%s](%s", sdkAlias, model.name, registry)
	if model.id != "" {
		call += fmt.Sprintf(", %s.WithIdentifier(%q)", readModelsAlias, model.id)
	}
	if model.generation != 0 {
		call += fmt.Sprintf(", %s.WithGeneration(%d)", readModelsAlias, model.generation)
	}
	return call + ")"
}
