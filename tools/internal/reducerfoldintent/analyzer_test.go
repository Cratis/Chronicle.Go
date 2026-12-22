// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package reducerfoldintent_test

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/reducers"
	"github.com/cratis/chronicle.go/tools/internal/reducerfoldintent"
	"github.com/cratis/chronicle.go/tools/testdata/reducerfoldintentconsumer"
	"golang.org/x/tools/go/analysis/analysistest"
)

func TestReducerFoldIntentDiagnostics(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Setenv("GOTOOLCHAIN", "local")
	t.Setenv("GOPROXY", "off")
	t.Setenv("GOFLAGS", "")
	dir, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	results := analysistest.Run(t, dir, reducerfoldintent.Analyzer, "./testdata/reducerfoldintentconsumer")
	if len(results) != 1 || len(results[0].Action.Diagnostics) != 1 {
		t.Fatal("expected only the reducer without a discoverable fold to produce a diagnostic")
	}
	result := results[0]
	diagnostic := result.Action.Diagnostics[0]
	start, end := result.Pass.Fset.Position(diagnostic.Pos), result.Pass.Fset.Position(diagnostic.End)
	if filepath.Base(start.Filename) != "folds.go" {
		t.Errorf("unexpected diagnostic file: %s", start.Filename)
	}
	if got := [4]int{start.Line, start.Column, end.Line, end.Column}; got != [4]int{30, 14, 30, 55} {
		t.Errorf("unexpected declaration range: %v–%v", start, end)
	}
	if diagnostic.Category != "CHR0065" || diagnostic.URL != "#CHR0065" {
		t.Errorf("unexpected diagnostic category or URL: %+v", diagnostic)
	}
}

func TestRuntimeReducerFoldIntentWitness(t *testing.T) {
	missing, refs, err := reducerfoldintentconsumer.CompilePair()
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 1 || refs[0].ID != "Changed" {
		t.Fatalf("expected the exported fold to bind Changed: %v", refs)
	}
	var failure *reducers.DeclarationError
	if !errors.Is(missing, chronicle.ErrInvalidConfiguration) || !errors.As(missing, &failure) {
		t.Fatalf("expected failure to discover a fold: %#v", missing)
	}
	if failure.Method != "" {
		t.Errorf("an undiscoverable fold cannot have been bound: %s", failure.Method)
	}
}
