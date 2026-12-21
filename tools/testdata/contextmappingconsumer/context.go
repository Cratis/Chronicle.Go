// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package contextmappingconsumer declares model-bound context mappings.
package contextmappingconsumer

type Changed struct{ Same string }

type Duplicate struct {
	Source string `chronicle:"context(Changed,from=namespace); context(Changed,from=eventSourceId)"` // want "^CHR0040:"
}

type References struct {
	Alias      string `chronicle:"context(@changed,from=namespace); context(@changed,from=eventSourceId)"`                                                    // want "^CHR0040:"
	GoType     string `chronicle:"context(go(\"example.com/events.Changed\"),from=namespace);context(go(\"example.com/events.Changed\"),from=eventSourceId)"` // want "^CHR0040:"
	Persisted  string `chronicle:"context(id(\"changed\",1),from=namespace);context(id(\"changed\",1),from=eventSourceId)"`                                   // want "^CHR0040:"
	OtherEvent string `chronicle:"context(Changed,from=namespace); context(Accounted,from=eventSourceId)"`
	OtherGen   string `chronicle:"context(id(\"changed\",1),from=namespace);context(id(\"changed\",2),from=eventSourceId)"`
	Implicit   string `chronicle:"context(id(\"changed\"),from=namespace);context(id(\"changed\",1),from=eventSourceId)"`
	OtherForm  string `chronicle:"context(Changed,from=namespace);context(@Changed,from=eventSourceId)"`
	OtherWrite string `chronicle:"set(Changed,from=Same);context(Changed,from=eventSourceId)"`
	Ignored    string `json:"-" chronicle:"context(Changed,from=namespace); context(Changed,from=eventSourceId)"`
}
