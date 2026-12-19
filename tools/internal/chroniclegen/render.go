// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen

import (
	"fmt"
	"go/format"
	"go/types"
	"strings"

	"golang.org/x/tools/go/packages"
)

const (
	sdkPath         = "github.com/cratis/chronicle.go"
	sdkAlias        = "chroniclesdk"
	eventsAlias     = "chronicleevents"
	readModelsAlias = "chroniclereadmodels"
	reducersAlias   = "chroniclereducers"
	reactorsAlias   = "chroniclereactors"
)

func render(pkg *packages.Package, registrations []artifact) ([]byte, error) {
	scope := pkg.Types.Scope()
	for _, name := range []string{"ChronicleArtifacts", "RegisterChronicleArtifacts"} {
		if obj := scope.Lookup(name); obj != nil {
			return nil, fmt.Errorf("%s: %s conflicts with the generated registration API", pkg.Fset.PositionFor(obj.Pos(), false), name)
		}
	}
	var source strings.Builder
	fmt.Fprintf(&source, "%s\n\npackage %s\n\n", header, pkg.Name)
	renderImports(&source, registrations)
	fmt.Fprintln(&source, "// ChronicleArtifacts holds the handles RegisterChronicleArtifacts registered.")
	fmt.Fprintln(&source, "type ChronicleArtifacts struct {")
	for _, reg := range registrations {
		switch reg.kind {
		case currentEvent, historicalEvent:
			fmt.Fprintf(&source, "%s %s.Type[%s]\n", reg.name, eventsAlias, reg.name)
		case readModel:
			fmt.Fprintf(&source, "%s %s.Model[%s]\n", reg.name, readModelsAlias, reg.name)
		}
	}
	fmt.Fprintln(&source, "}")
	fmt.Fprintln(&source)
	fmt.Fprintln(&source, "// RegisterChronicleArtifacts registers this package's //chronicle: declarations.")
	fmt.Fprintln(&source, "// On error the registry may be partially populated and must be discarded.")
	registry, artifacts, failure := local(scope, "registry"), local(scope, "a"), local(scope, "err")
	fmt.Fprintf(&source, "func RegisterChronicleArtifacts(%s *%s.Registry) (ChronicleArtifacts, error) {\n", registry, sdkAlias)
	fmt.Fprintf(&source, "var %s ChronicleArtifacts\nvar %s error\n", artifacts, failure)
	for _, reg := range registrations {
		fmt.Fprintf(&source, "%s\n", registration(reg, registry, artifacts, failure))
		fmt.Fprintf(&source, "if %s != nil { return %s, %s }\n", failure, artifacts, failure)
	}
	fmt.Fprintf(&source, "return %s, nil\n}\n", artifacts)
	formatted, err := format.Source([]byte(source.String()))
	if err != nil {
		return nil, fmt.Errorf("format registrations for %s: %w", pkg.ID, err)
	}
	return formatted, nil
}

func renderImports(source *strings.Builder, registrations []artifact) {
	aliases := make(map[string]bool)
	for _, r := range registrations {
		aliases[artifactImportAlias(r)] = true
	}
	fmt.Fprintf(source, "import (\n%s %q\n", sdkAlias, sdkPath)
	for _, entry := range []struct{ alias, subpackage string }{
		{eventsAlias, "events"}, {readModelsAlias, "readmodels"}, {reducersAlias, "reducers"}, {reactorsAlias, "reactors"},
	} {
		if aliases[entry.alias] {
			fmt.Fprintf(source, "%s %q\n", entry.alias, sdkPath+"/"+entry.subpackage)
		}
	}
	fmt.Fprint(source, ")\n\n")
}

func artifactImportAlias(r artifact) string {
	switch r.kind {
	case currentEvent, historicalEvent:
		return eventsAlias
	case readModel:
		return readModelsAlias
	case reducer:
		if r.id != "" || r.version != "" {
			return reducersAlias
		}
	case reactor:
		if r.id != "" {
			return reactorsAlias
		}
	}
	return ""
}

func registration(r artifact, registry, artifacts, failure string) string {
	call := ""
	switch r.kind {
	case reducer:
		return failure + " = " + reducerRegistration(r, registry, artifacts)
	case reactor:
		return failure + " = " + reactorRegistration(r, registry)
	case projectionFactory, constraintFactory, migrationFactory:
		return failure + " = " + definitionRegistration(r, registry, artifacts)
	case currentEvent, historicalEvent:
		call = eventRegistration(r, registry, artifacts)
	case readModel:
		call = readModelRegistration(r, registry)
	}
	return fmt.Sprintf("%s.%s, %s = %s", artifacts, r.name, failure, call)
}

// local avoids shadowing package-level types used as registration arguments.
func local(scope *types.Scope, name string) string {
	for scope.Lookup(name) != nil {
		name += "_"
	}
	return name
}
