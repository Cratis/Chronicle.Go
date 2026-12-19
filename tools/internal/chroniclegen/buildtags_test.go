// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen_test

import (
	"bytes"
	"path/filepath"
	"testing"

	"github.com/cratis/chronicle.go/tools/internal/chroniclegen"
)

const extraTag = "chroniclegen_extra"

func TestBuildTagDoesNotChangeRegistrationsInUnconstrainedFiles(t *testing.T) {
	offlineGo(t)
	dir := copyRegistrations(t)
	generate(t, chroniclegen.Config{Dir: dir, Tags: extraTag})
	if got, want := read(t, filepath.Join(dir, generatedFile)), read(t, filepath.Join(toolsDir, registrationFixture, generatedFile)); !bytes.Equal(got, want) {
		t.Fatalf("generation with build tag differs from checked-in output:\n%s", got)
	}
	// The tagged marker becomes a diagnostic only in the tagged selection.
	generate(t, chroniclegen.Config{Dir: toolsDir, Patterns: []string{"./testdata/generatorerrors/constrained"}, Check: true})
}
