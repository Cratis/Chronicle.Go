// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package reactorstorage_test

import (
	"testing"

	"github.com/cratis/chronicle.go/tools/internal/reactorstorage"
	"golang.org/x/tools/go/analysis/analysistest"
)

func TestDiagnostics(t *testing.T) {
	analysistest.Run(t, analysistest.TestData(), reactorstorage.Analyzer, "consumer")
}
