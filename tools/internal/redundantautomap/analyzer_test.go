// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package redundantautomap_test

import (
	"go/token"
	"path/filepath"
	"testing"

	"github.com/cratis/chronicle.go/tools/internal/redundantautomap"
	"github.com/cratis/chronicle.go/tools/testdata/automapconsumer"
	"golang.org/x/tools/go/analysis/analysistest"
)

func TestRedundantAutoMapDiagnostics(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Setenv("GOTOOLCHAIN", "local")
	t.Setenv("GOPROXY", "off")
	t.Setenv("GOFLAGS", "")
	dir, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	results := analysistest.Run(t, dir, redundantautomap.Analyzer, "./testdata/automapconsumer")
	if len(results) != 1 {
		t.Fatalf("got %d analyzed packages, want 1", len(results))
	}
	result := results[0]
	if len(result.Action.Diagnostics) != 4 {
		t.Fatalf("got %d diagnostics, want 4", len(result.Action.Diagnostics))
	}
	const message = "CHR0028: AutoMap is the default for a projection root; remove the redundant option"
	for _, diagnostic := range result.Action.Diagnostics {
		if diagnostic.Category != "CHR0028" || diagnostic.URL != "#CHR0028" || diagnostic.Message != message {
			t.Error("expected fixed CHR0028 category, URL fragment and payload-free message")
		}
		if len(diagnostic.Related) != 0 || len(diagnostic.SuggestedFixes) != 0 {
			t.Error("diagnostic must omit related information and suggested fixes")
		}
	}
	fset := result.Action.Package.Fset
	start, end := fset.Position(result.Action.Diagnostics[0].Pos), fset.Position(result.Action.Diagnostics[0].End)
	got := [2]token.Position{{Line: start.Line, Column: start.Column}, {Line: end.Line, Column: end.Column}}
	want := [2]token.Position{{Line: 23, Column: 52}, {Line: 23, Column: 59}}
	if filepath.Base(start.Filename) != "automap.go" || got != want {
		t.Errorf("got diagnostic range %v, want automap.go %v", got, want)
	}
}

func TestRuntimeRootAutoMapWitness(t *testing.T) {
	without, with, off, err := automapconsumer.Hashes()
	if err != nil {
		t.Fatal(err)
	}
	if with != without {
		t.Fatal("a root AutoMap option changed the compiled definition")
	}
	if off == without {
		t.Fatal("the definition hash does not distinguish NoAutoMap, so it cannot witness AutoMap")
	}
}
