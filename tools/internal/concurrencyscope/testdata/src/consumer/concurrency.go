// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package concurrencyconsumer

import sources "github.com/cratis/chronicle.go/eventsources"

type stream = sources.Stream

const shared = sources.EventSourceType | sources.EventStreamType

var _ = sources.Definition{
	Name:        "Orders",
	Concurrency: shared, // want "CHR0062"
	Streams: []stream{
		{Name: "Payments", Concurrency: sources.EventStreamID}, // want "CHR0062"
		{Name: "Items", Concurrency: sources.EventSourceID | shared},
		{Name: "Events", Concurrency: sources.NoDimensions},
		{Name: "Default"},
		{Name: "Invalid", Concurrency: 1 << 8},
	},
}

type unrelated sources.Stream

var _ = unrelated{Name: "Not a Chronicle declaration", Concurrency: shared}

func dynamic(dimensions sources.ConcurrencyDimensions) sources.Stream {
	return sources.Stream{Name: "Dynamic", Concurrency: dimensions}
}
