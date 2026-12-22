// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package main

import (
	"os"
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
	for name, value := range map[string]string{"GOWORK": "off", "GOTOOLCHAIN": "local", "GOPROXY": "off", "GOFLAGS": ""} {
		t.Setenv(name, value)
	}
	dir := t.TempDir()
	for _, file := range []string{"go.mod", "go.sum", "testdata/vetmetadata/declarations.go"} {
		data, err := os.ReadFile(filepath.Join("../..", file))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, filepath.Base(file)), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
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
	if err := chroniclegen.Generate(t.Context(), chroniclegen.Config{Dir: dir}); err != nil {
		t.Fatal(err)
	}
	if after := check(); !slices.Equal(before, after) {
		t.Fatalf("diagnostics without generated code = %v, with = %v", before, after)
	}
}
