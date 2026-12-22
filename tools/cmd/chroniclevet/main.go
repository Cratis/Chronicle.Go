// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Command chroniclevet checks Chronicle declarations through the Go vet protocol.
package main

import (
	"github.com/cratis/chronicle.go/tools/internal/automapcollision"
	"github.com/cratis/chronicle.go/tools/internal/childcollectionautomap"
	"github.com/cratis/chronicle.go/tools/internal/concurrencyscope"
	"github.com/cratis/chronicle.go/tools/internal/duplicatecontextmapping"
	"github.com/cratis/chronicle.go/tools/internal/eventalias"
	"github.com/cratis/chronicle.go/tools/internal/eventnullability"
	"github.com/cratis/chronicle.go/tools/internal/eventprotection"
	"github.com/cratis/chronicle.go/tools/internal/keyredirectionpii"
	"github.com/cratis/chronicle.go/tools/internal/migrationidentity"
	"github.com/cratis/chronicle.go/tools/internal/modelmappingsource"
	"github.com/cratis/chronicle.go/tools/internal/projectionclear"
	"github.com/cratis/chronicle.go/tools/internal/reactoronceonly"
	"github.com/cratis/chronicle.go/tools/internal/reactorstorage"
	"github.com/cratis/chronicle.go/tools/internal/reducerfoldintent"
	"github.com/cratis/chronicle.go/tools/internal/redundantautomap"
	"github.com/cratis/chronicle.go/tools/internal/redundantmapping"
	"github.com/cratis/chronicle.go/tools/internal/reservedsubject"
	"golang.org/x/tools/go/analysis/unitchecker"
)

func main() {
	unitchecker.Main(eventprotection.Analyzer, eventnullability.Analyzer, migrationidentity.Analyzer, reservedsubject.Analyzer, projectionclear.Analyzer, redundantautomap.Analyzer, redundantmapping.Analyzer, automapcollision.Analyzer, childcollectionautomap.Analyzer, duplicatecontextmapping.Analyzer, modelmappingsource.Analyzer, eventalias.Analyzer, reducerfoldintent.Analyzer, concurrencyscope.Analyzer, reactoronceonly.Analyzer, reactorstorage.Analyzer, keyredirectionpii.Analyzer)
}
