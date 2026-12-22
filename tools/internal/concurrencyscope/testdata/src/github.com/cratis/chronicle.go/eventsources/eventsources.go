// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package eventsources

type Name string

type ConcurrencyDimensions int32

const (
	NoDimensions    ConcurrencyDimensions = 0
	EventSourceID   ConcurrencyDimensions = 1
	EventSourceType ConcurrencyDimensions = 2
	EventStreamType ConcurrencyDimensions = 4
	EventStreamID   ConcurrencyDimensions = 8
)

type Definition struct {
	Name        Name
	Description string
	Concurrency ConcurrencyDimensions
	Streams     []Stream
}

type Stream struct {
	Name        string
	Description string
	Concurrency ConcurrencyDimensions
}
