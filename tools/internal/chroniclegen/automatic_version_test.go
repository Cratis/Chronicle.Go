// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen_test

import (
	"bytes"
	"errors"
	"maps"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/cratis/chronicle.go/tools/internal/chroniclegen"
)

var automaticVersionSource = map[string]string{
	"go.mod": "module example.com/automatic\n\ngo 1.26.0\n",
	"orders/reducer.go": `package orders

import (
	"path"

	"example.com/automatic/rates"
)

//chronicle:readmodel
type Summary struct{ Total int }

//chronicle:reducer model=Summary version=auto
type Totals struct{ rule rule }

func NewTotals() *Totals { return &Totals{rule: doubled{}} }

func (t *Totals) Place(name string, current *Summary) *Summary {
	return &Summary{Total: t.rule.apply(limit(len(path.Base(name)))) * rates.Current()}
}
`,
	"orders/rules.go": `package orders

type rule interface{ apply(int) int }

type doubled struct{}

func (doubled) apply(value int) int { return value * 2 }

const (
	unused = iota
	maximum
)

func limit(value int) int { return min(value, maximum) }

func unrelated() int { return 1 }
`,
	"rates/rates.go": "package rates\n\nvar rate = 3\n\nfunc Current() int { return rate }\n",
}

func TestAutomaticVersionFollowsTheSourceAReducerReaches(t *testing.T) {
	skipUnderRace(t)
	t.Parallel()
	original := automaticVersionOf(t, nil)
	for _, tc := range []struct {
		name, file, old, new string
		same                 bool
	}{
		{"fold body", "orders/reducer.go", "* rates.Current()", "+ rates.Current()", false},
		{"constructor", "orders/reducer.go", "&Totals{rule: doubled{}}", "&Totals{}", false},
		{"helper", "orders/rules.go", "min(value, maximum)", "max(value, maximum)", false},
		{"method called through an interface", "orders/rules.go", "value * 2", "value * 4", false},
		{"constant group", "orders/rules.go", "unused = iota", "unused = iota + 1", false},
		{"variable in another package", "rates/rates.go", "rate = 3", "rate = 4", false},
		{"import with the same name", "orders/reducer.go", `"path"`, `path "path/filepath"`, false},
		{"comment and formatting", "orders/rules.go", "{ return min(value, maximum) }", "{\n\t// Keep small.\n\treturn min(value,  maximum)\n}", true},
		{"unreached function", "orders/rules.go", "{ return 1 }", "{ return 2 }", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			source := maps.Clone(automaticVersionSource)
			if !strings.Contains(source[tc.file], tc.old) {
				t.Fatalf("%s does not contain %q", tc.file, tc.old)
			}
			source[tc.file] = strings.Replace(source[tc.file], tc.old, tc.new, 1)
			if changed := automaticVersionOf(t, source); (changed == original) != tc.same {
				t.Errorf("version = %s, original = %s, want same: %v", changed, original, tc.same)
			}
		})
	}
}

func TestCheckRejectsAChangedReducerBodyWithAutomaticVersion(t *testing.T) {
	skipUnderRace(t)
	t.Parallel()
	dir := writeModule(t, automaticVersionSource)
	config := chroniclegen.Config{Dir: dir, Patterns: []string{"./orders"}}
	generate(t, config)
	config.Check = true
	generate(t, config)
	write(t, filepath.Join(dir, "rates/rates.go"), []byte("package rates\n\nfunc Current() int { return 5 }\n"))
	if err := chroniclegen.Generate(t.Context(), config); err == nil {
		t.Fatal("check accepted a reducer whose helper changed")
	}
}

func TestAutomaticVersionRefusesBuildConstrainedSource(t *testing.T) {
	skipUnderRace(t)
	t.Parallel()
	source := maps.Clone(automaticVersionSource)
	source["rates/rates.go"] = "//go:build !special\n\n" + source["rates/rates.go"]
	var stderr bytes.Buffer
	err := chroniclegen.Generate(t.Context(), chroniclegen.Config{
		Dir: writeModule(t, source), Patterns: []string{"./orders"}, Stderr: &stderr,
	})
	if !errors.Is(err, chroniclegen.ErrDiagnostics) || !strings.Contains(stderr.String(), "CHG012") {
		t.Fatalf("error = %v, diagnostics = %s", err, &stderr)
	}
}

var generatedVersion = regexp.MustCompile(`WithVersion\("(auto-[0-9a-f]{64})"\)`)

func automaticVersionOf(t *testing.T, source map[string]string) string {
	t.Helper()
	if source == nil {
		source = automaticVersionSource
	}
	dir := writeModule(t, source)
	generate(t, chroniclegen.Config{Dir: dir, Patterns: []string{"./orders"}})
	match := generatedVersion.FindSubmatch(read(t, filepath.Join(dir, "orders", generatedFile)))
	if match == nil {
		t.Fatal("generated registration has no automatic version")
	}
	return string(match[1])
}

func writeModule(t *testing.T, source map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, text := range source {
		write(t, filepath.Join(dir, name), []byte(text))
	}
	return dir
}
