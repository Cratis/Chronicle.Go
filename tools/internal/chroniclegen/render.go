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
	sdkPath     = "github.com/cratis/chronicle.go"
	sdkAlias    = "chroniclesdk"
	eventsAlias = "chronicleevents"
)

func render(pkg *packages.Package, events []event) ([]byte, error) {
	scope := pkg.Types.Scope()
	for _, name := range []string{"ChronicleArtifacts", "RegisterChronicleArtifacts"} {
		if obj := scope.Lookup(name); obj != nil {
			return nil, fmt.Errorf("%s: %s conflicts with the generated registration API", pkg.Fset.PositionFor(obj.Pos(), false), name)
		}
	}
	var source strings.Builder
	fmt.Fprintf(&source, "%s\n\npackage %s\n\n", header, pkg.Name)
	fmt.Fprintf(&source, "import (\n%s %q\n%s %q\n)\n\n", sdkAlias, sdkPath, eventsAlias, sdkPath+"/events")
	fmt.Fprintln(&source, "// ChronicleArtifacts holds the handles RegisterChronicleArtifacts registered.")
	fmt.Fprintln(&source, "type ChronicleArtifacts struct {")
	for _, e := range events {
		fmt.Fprintf(&source, "%s %s.Type[%s]\n", e.name, eventsAlias, e.name)
	}
	fmt.Fprintln(&source, "}")
	fmt.Fprintln(&source)
	fmt.Fprintln(&source, "// RegisterChronicleArtifacts registers this package's //chronicle: declarations.")
	fmt.Fprintln(&source, "// On error the registry may be partially populated and must be discarded.")
	registry, artifacts, failure := local(scope, "registry"), local(scope, "a"), local(scope, "err")
	fmt.Fprintf(&source, "func RegisterChronicleArtifacts(%s *%s.Registry) (ChronicleArtifacts, error) {\n", registry, sdkAlias)
	fmt.Fprintf(&source, "var %s ChronicleArtifacts\nvar %s error\n", artifacts, failure)
	for _, e := range events {
		fmt.Fprintf(&source, "%s.%s, %s = %s\n", artifacts, e.name, failure, registration(e, registry, artifacts))
		fmt.Fprintf(&source, "if %s != nil { return %s, %s }\n", failure, artifacts, failure)
	}
	fmt.Fprintf(&source, "return %s, nil\n}\n", artifacts)
	formatted, err := format.Source([]byte(source.String()))
	if err != nil {
		return nil, fmt.Errorf("format registrations for %s: %w", pkg.ID, err)
	}
	return formatted, nil
}

func registration(e event, registry, artifacts string) string {
	var call string
	if e.kind == historicalEvent {
		call = fmt.Sprintf("%s.RegisterEventGeneration[%s, %s](%s, %s.%s, %d", sdkAlias, e.name, e.current, registry, artifacts, e.current, e.generation)
	} else {
		call = fmt.Sprintf("%s.RegisterEvent[%s](%s", sdkAlias, e.name, registry)
		if e.generation != 0 {
			call += fmt.Sprintf(", %s.WithGeneration(%d)", eventsAlias, e.generation)
		}
	}
	if e.id != "" {
		call += fmt.Sprintf(", %s.WithID(%q)", eventsAlias, e.id)
	}
	return call + ")"
}

// local avoids shadowing package-level types used as registration arguments.
func local(scope *types.Scope, name string) string {
	for scope.Lookup(name) != nil {
		name += "_"
	}
	return name
}
