// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package reactoronceonly_test

import (
	"path/filepath"
	"testing"

	"github.com/cratis/chronicle.go/tools/internal/reactoronceonly"
	"golang.org/x/tools/go/analysis/analysistest"
)

func TestDiagnostics(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Setenv("GOTOOLCHAIN", "local")
	t.Setenv("GOPROXY", "off")
	t.Setenv("GOFLAGS", "")
	dir, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	analysistest.Run(t, dir, reactoronceonly.Analyzer, "./testdata/reactoronceonlyconsumer")
}
