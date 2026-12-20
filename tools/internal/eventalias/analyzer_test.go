// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package eventalias_test

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/declarations"
	"github.com/cratis/chronicle.go/tools/internal/eventalias"
	"github.com/cratis/chronicle.go/tools/testdata/eventaliasconsumer"
	"golang.org/x/tools/go/analysis/analysistest"
)

func TestEventAliasDiagnostics(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Setenv("GOTOOLCHAIN", "local")
	t.Setenv("GOPROXY", "off")
	t.Setenv("GOFLAGS", "")
	dir, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	results := analysistest.Run(t, dir, eventalias.Analyzer, "./testdata/eventaliasconsumer")
	if len(results) != 1 || len(results[0].Action.Diagnostics) != 1 {
		t.Fatal("expected only the proven unbound alias to produce a diagnostic")
	}
	result := results[0]
	diagnostic := result.Action.Diagnostics[0]
	start, end := result.Pass.Fset.Position(diagnostic.Pos), result.Pass.Fset.Position(diagnostic.End)
	if filepath.Base(start.Filename) != "aliases.go" {
		t.Errorf("unexpected diagnostic file: %s", start.Filename)
	}
	if got := [4]int{start.Line, start.Column, end.Line, end.Column}; got != [4]int{37, 9, 37, 77} {
		t.Errorf("unexpected declaration range: %v–%v", start, end)
	}
	if diagnostic.Category != "CHR0003" || diagnostic.URL != "#CHR0003" {
		t.Errorf("unexpected diagnostic category or URL: %+v", diagnostic)
	}
}

func TestRuntimeEventAliasWitness(t *testing.T) {
	missing, bound := eventaliasconsumer.CompilePair()
	if bound != nil {
		t.Fatalf("binding the alias did not compile: %v", bound)
	}
	var failure *declarations.DeclarationError
	if !errors.Is(missing, chronicle.ErrInvalidConfiguration) || !errors.As(missing, &failure) {
		t.Fatalf("expected the unbound reference to fail compilation: %#v", missing)
	}
	if got := [3]string{failure.GoField, failure.Directive, failure.EventReference}; got != [3]string{"Title", "set", "@rename"} {
		t.Errorf("unexpected declaration failure: %v", got)
	}
}
