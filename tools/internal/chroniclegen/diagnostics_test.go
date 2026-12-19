// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/cratis/chronicle.go/tools/internal/chroniclegen"
)

const errorFixtures = "testdata/generatorerrors"

func TestMarkerDiagnosticsPreventWritesInAllSelectedPackages(t *testing.T) {
	offlineGo(t)
	dir := copyRegistrations(t)
	cases := []struct {
		name  string
		files []string
		want  []string
	}{
		{"collision", []string{"events.go"}, []string{"events.go:6:6: CHG010"}},
		{"conflicting", []string{"events.go"}, []string{"events.go:7:1: CHG003"}},
		{"constrained", []string{"events.go", "tagged.go"}, []string{"tagged.go:8:1: CHG009"}},
		{"duplicateid", []string{"events.go"}, []string{"events.go:9:1: CHG004"}},
		{"generation", []string{"events.go"}, []string{
			"events.go:6:1: CHG007", "events.go:9:1: CHG007", "events.go:14:1: CHG007", "events.go:17:1: CHG007",
		}},
		{"malformed", []string{"events.go"}, []string{
			"events.go:6:1: CHG001", "events.go:9:1: CHG001", "events.go:12:1: CHG001", "events.go:15:1: CHG001",
		}},
		{"manual", []string{"events.go"}, []string{"events.go:17:22: CHG005", "events.go:21:15: CHG005"}},
		{"misplaced", []string{"events.go"}, []string{
			"events.go:6:1: CHG002", "events.go:9:1: CHG002", "events.go:12:1: CHG002", "events.go:15:1: CHG002",
		}},
	}
	var want []string
	patterns := []string{"."}
	for _, tc := range cases {
		patterns = append(patterns, "./"+tc.name)
		for _, file := range tc.files {
			write(t, filepath.Join(dir, tc.name, file), read(t, filepath.Join(toolsDir, errorFixtures, tc.name, file)))
		}
		for _, diagnostic := range tc.want {
			want = append(want, filepath.Join(tc.name, diagnostic))
		}
	}
	var stderr bytes.Buffer
	err := chroniclegen.Generate(t.Context(), chroniclegen.Config{Dir: dir, Tags: extraTag, Patterns: patterns, Stderr: &stderr})
	if !errors.Is(err, chroniclegen.ErrDiagnostics) {
		t.Fatalf("generation error = %v, want marker diagnostics", err)
	}
	var got []string
	for line := range strings.Lines(stderr.String()) {
		line = strings.TrimPrefix(line, dir+string(filepath.Separator))
		position, codeAndMessage, _ := strings.Cut(line, ": ")
		code, _, _ := strings.Cut(codeAndMessage, ": ")
		got = append(got, position+": "+code)
	}
	if !slices.Equal(got, want) {
		t.Errorf("diagnostics = %q, want %q", got, want)
	}
	for _, pattern := range patterns {
		path := filepath.Join(dir, pattern, generatedFile)
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("generation with marker errors should not write %s, stat error = %v", path, err)
		}
	}
}

func TestUnownedOutputIsNeverReplaced(t *testing.T) {
	offlineGo(t)
	dir := copyModule(t)
	for _, file := range []string{"events.go", generatedFile} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(toolsDir, errorFixtures, "unowned", file)))
	}
	path := filepath.Join(dir, generatedFile)
	before := read(t, path)
	if err := chroniclegen.Generate(t.Context(), chroniclegen.Config{Dir: dir}); err == nil {
		t.Fatal("generation accepted an unowned output file")
	}
	if !bytes.Equal(read(t, path), before) {
		t.Fatal("generation replaced an unowned output file")
	}
}
