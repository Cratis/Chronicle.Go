// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen_test

import (
	"path/filepath"
	"slices"
	"testing"

	"github.com/cratis/chronicle.go/tools/internal/chroniclegen"
	"github.com/cratis/chronicle.go/tools/internal/eventprotection"
	"github.com/cratis/chronicle.go/tools/internal/reservedsubject"
	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/analysistest"
)

func TestGeneratedMetadataDoesNotChangeDiagnostics(t *testing.T) {
	dir := copyModule(t)
	const source = "declarations.go"
	write(t, filepath.Join(dir, source), read(t, filepath.Join(toolsDir, "testdata/vetmetadata", source)))
	analyzer := &analysis.Analyzer{
		Name: "chroniclemetadataequivalence",
		Doc:  "check event protection and reserved read model names",
		Run: func(pass *analysis.Pass) (any, error) {
			if _, err := eventprotection.Analyzer.Run(pass); err != nil {
				return nil, err
			}
			return reservedsubject.Analyzer.Run(pass)
		},
	}
	type finding struct{ start, end, category, message string }
	check := func() []finding {
		t.Helper()
		var findings []finding
		for _, result := range analysistest.Run(t, dir, analyzer, ".") {
			for _, diagnostic := range result.Action.Diagnostics {
				positions := result.Action.Package.Fset
				findings = append(findings, finding{positions.Position(diagnostic.Pos).String(), positions.Position(diagnostic.End).String(), diagnostic.Category, diagnostic.Message})
			}
		}
		return findings
	}
	before := check()
	generate(t, chroniclegen.Config{Dir: dir})
	if after := check(); !slices.Equal(before, after) {
		t.Fatalf("diagnostics without generated code = %v, with = %v", before, after)
	}
}
