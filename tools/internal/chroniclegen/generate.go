// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"io"
	"os"
	"path/filepath"
	"slices"

	"golang.org/x/tools/go/packages"
)

// Config selects packages in the working module. An empty Dir uses the current
// directory, and empty Patterns select ".". Tags is a comma-separated build tag
// list. Check reports stale output without writing. Nil Stderr uses os.Stderr.
type Config struct {
	Dir      string
	Patterns []string
	Tags     string
	Check    bool
	Stderr   io.Writer
}

// ErrDiagnostics indicates that marker diagnostics have been written to Stderr.
var ErrDiagnostics = errors.New("invalid Chronicle markers")

// Generate validates the Chronicle markers in every selected package before
// writing, deleting or checking any generated file.
func Generate(ctx context.Context, config Config) error {
	patterns := config.Patterns
	if len(patterns) == 0 {
		patterns = []string{"."}
	}
	load := &packages.Config{
		Context: ctx,
		Dir:     config.Dir,
		Mode:    packages.NeedName | packages.NeedFiles | packages.NeedModule,
		Overlay: map[string][]byte{},
	}
	if config.Tags != "" {
		load.BuildFlags = []string{"-tags=" + config.Tags}
	}
	outputs, err := listOutputs(load, patterns)
	if err != nil {
		return err
	}
	load.Mode |= packages.NeedSyntax | packages.NeedTypes | packages.NeedTypesInfo | packages.NeedCompiledGoFiles
	loaded, err := packages.Load(load, patterns...)
	if err != nil {
		return fmt.Errorf("load selected packages: %w", err)
	}
	if err := analyzePackages(load, loaded, outputs, config.Stderr); err != nil {
		return err
	}
	if anyPackageErrors(loaded) {
		// Hand-written callers can reference the generated API. Recheck with
		// the new output before treating errors from the stub as real failures.
		if err := validateWithOutput(load, patterns, outputs, config.Stderr); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return applyOutputs(outputs, config.Check)
}

func listOutputs(load *packages.Config, patterns []string) (map[string]*output, error) {
	listed, err := packages.Load(load, patterns...)
	if err != nil {
		return nil, fmt.Errorf("list selected packages: %w", err)
	}
	if len(listed) == 0 {
		return nil, errors.New("no packages matched")
	}
	outputs := make(map[string]*output, len(listed))
	for _, pkg := range listed {
		out, err := prepareOutput(pkg, load.Overlay)
		if err != nil {
			return nil, err
		}
		outputs[pkg.Dir] = out
	}
	return outputs, nil
}

func prepareOutput(pkg *packages.Package, overlay map[string][]byte) (*output, error) {
	if pkg.Dir == "" {
		if err := packageErrors(pkg); err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("could not locate package %s", pkg.ID)
	}
	if pkg.Module == nil || !pkg.Module.Main {
		return nil, fmt.Errorf("%s: select packages in the current module, not dependencies", pkg.ID)
	}
	path := filepath.Join(pkg.Dir, filename)
	content, err := readOutput(path)
	if err != nil {
		return nil, err
	}
	out := &output{path: path, existing: content}
	if content == nil {
		return out, nil
	}
	name, err := sourcePackageName(pkg, path)
	if err != nil {
		return nil, err
	}
	overlay[path] = []byte("package " + name + "\n")
	return out, nil
}

func sourcePackageName(pkg *packages.Package, generated string) (string, error) {
	for _, path := range pkg.GoFiles {
		if path != generated {
			file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.PackageClauseOnly)
			if err != nil {
				return "", err
			}
			return file.Name.Name, nil
		}
	}
	if pkg.Name != "" {
		return pkg.Name, nil
	}
	return "", fmt.Errorf("%s: could not determine package name", generated)
}

func analyzePackages(load *packages.Config, loaded []*packages.Package, outputs map[string]*output, stderr io.Writer) error {
	var diagnostics []diagnostic
	var renderErrors error
	sources := newSourceIndex(load, loaded)
	for _, pkg := range loaded {
		out, ok := outputs[pkg.Dir]
		if !ok {
			return fmt.Errorf("could not locate output for package %s", pkg.ID)
		}
		artifacts, issues := analyzeArtifacts(pkg)
		diagnostics = append(diagnostics, issues...)
		if len(artifacts) == 0 || len(issues) != 0 {
			continue
		}
		issues, err := sources.resolveAutomaticVersions(pkg, artifacts)
		if err != nil {
			return err
		}
		if len(issues) != 0 {
			diagnostics = append(diagnostics, issues...)
			continue
		}
		generated, err := render(pkg, artifacts)
		out.generated = generated
		renderErrors = errors.Join(renderErrors, err)
	}
	if len(diagnostics) != 0 {
		return reportDiagnostics(stderr, diagnostics)
	}
	return renderErrors
}

func anyPackageErrors(loaded []*packages.Package) bool {
	return slices.ContainsFunc(loaded, func(pkg *packages.Package) bool { return len(pkg.Errors) != 0 })
}

func validateWithOutput(load *packages.Config, patterns []string, outputs map[string]*output, stderr io.Writer) error {
	for _, out := range outputs {
		if out.generated != nil {
			load.Overlay[out.path] = out.generated
		}
	}
	verified, err := packages.Load(load, patterns...)
	if err != nil {
		return fmt.Errorf("load packages with generated registrations: %w", err)
	}
	return validateOutputPackages(verified, stderr)
}

func packageErrors(pkg *packages.Package) error {
	var failures []error
	for _, issue := range pkg.Errors {
		failures = append(failures, issue)
	}
	return errors.Join(failures...)
}

type diagnostic struct {
	pos           token.Position
	code, message string
}

func reportDiagnostics(stderr io.Writer, issues []diagnostic) error {
	if stderr == nil {
		stderr = os.Stderr
	}
	slices.SortFunc(issues, func(a, b diagnostic) int {
		return cmp.Or(cmp.Compare(a.pos.Filename, b.pos.Filename), cmp.Compare(a.pos.Line, b.pos.Line),
			cmp.Compare(a.pos.Column, b.pos.Column), cmp.Compare(a.code, b.code))
	})
	for _, issue := range issues {
		if _, err := fmt.Fprintf(stderr, "%s: %s: %s\n", issue.pos, issue.code, issue.message); err != nil {
			return err
		}
	}
	return ErrDiagnostics
}
