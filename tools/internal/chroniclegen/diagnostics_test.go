// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/cratis/chronicle.go/tools/internal/chroniclegen"
)

const errorFixtures = "testdata/generatorerrors"

func TestMarkerDiagnosticsPreventWritesInAllSelectedPackages(t *testing.T) {
	t.Parallel()
	dir := copyRegistrations(t)
	cases := []struct {
		name  string
		files []string
		want  []string
	}{
		{"collision", []string{"events.go"}, []string{"events.go:6:6: CHG010"}},
		{"conflicting", []string{"events.go"}, []string{"events.go:7:1: CHG003"}},
		{"constrained", []string{"events.go", "tagged.go"}, []string{"tagged.go:8:1: CHG009"}},
		{"constructors", []string{"reducers.go"}, []string{"reducers.go:9:1: CHG008", "reducers.go:18:6: CHG008: BT006"}},
		{"definitions", []string{"definitions.go"}, []string{
			"definitions.go:17:6: CHG008", "definitions.go:19:1: CHG006", "definitions.go:24:1: CHG007",
			"definitions.go:29:1: CHG001", "definitions.go:32:1: CHG002", "definitions.go:40:1: CHG002", "definitions.go:49:19: CHG005",
		}},
		{"duplicateid", []string{"events.go"}, []string{"events.go:9:1: CHG004"}},
		{"generation", []string{"events.go"}, []string{
			"events.go:6:1: CHG007", "events.go:9:1: CHG007", "events.go:14:1: CHG007", "events.go:17:1: CHG007", "events.go:20:1: CHG007",
		}},
		{"ignoredconstructor", []string{"reducers.go"}, []string{"reducers.go:13:6: CHG008"}},
		{"malformed", []string{"events.go"}, []string{
			"events.go:6:1: CHG001", "events.go:9:1: CHG001", "events.go:12:1: CHG001", "events.go:15:1: CHG001",
		}},
		{"manual", []string{"events.go"}, []string{
			"events.go:17:22: CHG005", "events.go:21:15: CHG005", "events.go:34:20: CHG005", "events.go:38:13: CHG005",
		}},
		{"misplaced", []string{"events.go"}, []string{
			"events.go:6:1: CHG002", "events.go:9:1: CHG002", "events.go:12:1: CHG002", "events.go:15:1: CHG002",
		}},
		{"model", []string{"reducers.go"}, []string{"reducers.go:14:1: CHG006", "reducers.go:19:1: CHG006", "reducers.go:24:1: CHG006"}},
		{"reactors", []string{"reactors.go"}, []string{"reactors.go:8:1: CHG008", "reactors.go:17:13: CHG005", "reactors.go:20:1: CHG001"}},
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
		got = append(got, positionAndCode(line))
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

func TestMarkerOwnershipChecksManualCallsUsingGeneratedHandles(t *testing.T) {
	skipUnderRace(t)
	t.Parallel()
	dir := copyRegistrations(t)
	path := filepath.Join(dir, generatedFile)
	before := append(read(t, filepath.Join(toolsDir, registrationFixture, generatedFile)), []byte("\n// stale\n")...)
	write(t, path, before)
	write(t, filepath.Join(dir, "manual.go"), []byte(`package registrations

import "github.com/cratis/chronicle.go"

func registerManually(registry *chronicle.Registry, artifacts ChronicleArtifacts) error {
	return chronicle.RegisterReducer[*OrderReducer](registry, artifacts.OrderSummary, NewOrderReducer)
}
`))
	var stderr bytes.Buffer
	err := chroniclegen.Generate(t.Context(), chroniclegen.Config{Dir: dir, Stderr: &stderr})
	if !errors.Is(err, chroniclegen.ErrDiagnostics) {
		t.Fatalf("generation error = %v, want marker diagnostics", err)
	}
	got := positionAndCode(strings.TrimPrefix(strings.TrimSpace(stderr.String()), dir+string(filepath.Separator)))
	if got != "manual.go:6:19: CHG005" {
		t.Errorf("diagnostic = %q, want CHG005 on the handwritten registration", got)
	}
	if !bytes.Equal(read(t, path), before) {
		t.Error("generation with marker errors changed the output")
	}
}

type factoryUniquenessCase struct {
	name, marker, replacement string
	first, duplicate          string
	keys                      []string
}

func TestDefinitionFactoryUniqueness(t *testing.T) {
	t.Parallel()
	definitions := read(t, filepath.Join(toolsDir, registrationFixture, "definitions", "definitions.go"))
	cases := []factoryUniquenessCase{
		{name: "distinct factories"},
		{
			name: "projection model", marker: "projection id=other-accounts model=OtherView",
			replacement: "projection id=other-accounts model=AccountView",
			first:       "DefineProjection", duplicate: "AlsoDefineProjection", keys: []string{"AccountView"},
		},
		{
			name: "constraint names", marker: "constraint names=Account-Number,other-account",
			replacement: "constraint names=account-opened,account-number",
			first:       "DefineConstraints", duplicate: "AlsoDefineConstraints", keys: []string{"account-opened", "account-number"},
		},
		{
			name: "migration source", marker: "migration upgrade=MiddleOther previous=LegacyOther",
			replacement: "migration upgrade=AccountOpened previous=LegacyAccountOpened",
			first:       "DefineMigration", duplicate: "AlsoDefineMigration", keys: []string{"AccountOpened"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.check(t, definitions)
		})
	}
}

func (tc factoryUniquenessCase) check(t *testing.T, definitions []byte) {
	t.Helper()
	dir := copyModule(t)
	more := additionalFactories
	if tc.marker != "" {
		more = strings.Replace(more, "//chronicle:"+tc.marker, "//chronicle:"+tc.replacement, 1)
	}
	firstFile := factorySource{filepath.Join(dir, "definitions.go"), definitions}
	secondFile := factorySource{filepath.Join(dir, "more.go"), []byte(more)}
	write(t, firstFile.path, firstFile.contents)
	write(t, secondFile.path, secondFile.contents)

	var stderr bytes.Buffer
	err := chroniclegen.Generate(t.Context(), chroniclegen.Config{Dir: dir, Stderr: &stderr})
	if len(tc.keys) == 0 {
		if err != nil {
			t.Fatalf("generation rejected distinct factories: %v\n%s", err, &stderr)
		}
		return
	}
	if !errors.Is(err, chroniclegen.ErrDiagnostics) {
		t.Fatalf("generation error = %v, want duplicate diagnostics\n%s", err, &stderr)
	}
	positions := factoryConflictPositions{
		first:     firstFile.markerPosition(tc.first),
		duplicate: secondFile.markerPosition(tc.duplicate),
	}
	tc.checkDiagnostics(t, stderr.String(), positions)
}

type factoryConflictPositions struct{ first, duplicate string }

type factorySource struct {
	path     string
	contents []byte
}

func (f factorySource) markerPosition(callback string) string {
	before, _, _ := bytes.Cut(f.contents, []byte("\nfunc "+callback+"("))
	return fmt.Sprintf("%s:%d:1", f.path, bytes.Count(before, []byte("\n"))+1)
}

func (tc factoryUniquenessCase) checkDiagnostics(t *testing.T, stderr string, positions factoryConflictPositions) {
	t.Helper()
	lines := slices.Collect(strings.Lines(stderr))
	if len(lines) != len(tc.keys) {
		t.Fatalf("got %d diagnostics, want %d:\n%s", len(lines), len(tc.keys), stderr)
	}
	for _, key := range tc.keys {
		required := []string{tc.first, tc.duplicate, strconv.Quote(key)}
		found := slices.ContainsFunc(lines, func(line string) bool {
			words := strings.Fields(line)
			missing := slices.ContainsFunc(required, func(word string) bool { return !slices.Contains(words, word) })
			return !missing && strings.Contains(line, positions.first) && positionAndCode(line) == positions.duplicate+": CHG011"
		})
		if !found {
			t.Errorf("no diagnostic identifies both declarations for duplicate %q:\n%s", key, stderr)
		}
	}
}

const additionalFactories = `package definitions

import (
	"context"

	"github.com/cratis/chronicle.go/constraints"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/projections"
)

//chronicle:readmodel
type OtherView struct{}

//chronicle:event generation=3
type LatestOther struct{}

//chronicle:event-generation current=LatestOther generation=2
type MiddleOther struct{}

//chronicle:event-generation current=LatestOther generation=1
type LegacyOther struct{}

//chronicle:projection id=other-accounts model=OtherView
func AlsoDefineProjection(context.Context, *Settings) (projections.Declaration, error) {
	return projections.Declaration{}, nil
}

//chronicle:constraint names=Account-Number,other-account
func AlsoDefineConstraints(context.Context, *Settings) ([]constraints.Definition, error) {
	return nil, nil
}

//chronicle:migration upgrade=MiddleOther previous=LegacyOther
func AlsoDefineMigration(context.Context, *Settings) (events.MigrationDeclaration, error) {
	return events.MigrationDeclaration{}, nil
}

//chronicle:migration upgrade=LatestOther previous=MiddleOther
func DefineLatestMigration(context.Context, *Settings) (events.MigrationDeclaration, error) {
	return events.MigrationDeclaration{}, nil
}
`

func positionAndCode(line string) string {
	position, codeAndMessage, _ := strings.Cut(line, ": ")
	code, message, _ := strings.Cut(codeAndMessage, ": ")
	if subcode, _, _ := strings.Cut(message, ": "); code == "CHG008" && strings.HasPrefix(subcode, "BT") {
		code += ": " + subcode
	}
	return position + ": " + code
}

func TestUnownedOutputIsNeverReplaced(t *testing.T) {
	t.Parallel()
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
