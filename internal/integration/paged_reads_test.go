//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"slices"
	"testing"

	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
)

func TestKernelEventSequencePagingAndLatest(t *testing.T) {
	ctx, sequence := batchFixture(t)
	result, err := sequence.AppendBatch(ctx, []eventsequences.Entry{
		{Source: "selected", Event: BatchOpened{"first"}},
		{Source: "other", Event: BatchChanged{"second"}},
		{Source: "selected", Event: BatchOpened{"third"}},
	})
	if err != nil || result.Err() != nil || !slices.Equal(result.Positions, []events.SequenceNumber{0, 1, 2}) {
		t.Fatalf("seed page history: %+v %v", result, err)
	}
	positions := func(page eventsequences.Page) []events.SequenceNumber {
		var out []events.SequenceNumber
		for _, event := range page.Events {
			out = append(out, event.Context.SequenceNumber)
		}
		return out
	}
	filter := eventsequences.PageFilter{Tags: []events.Tag{"opened"}}
	request := eventsequences.ForwardPage(nil, 1, filter)
	first, err := sequence.ReadPage(ctx, request)
	if err != nil || !slices.Equal(positions(first), []events.SequenceNumber{0}) || first.Next == nil {
		t.Fatalf("first forward page: %+v %v", first, err)
	}
	request.From = first.Next
	end, err := sequence.ReadPage(ctx, request)
	if err != nil || !slices.Equal(positions(end), []events.SequenceNumber{2}) || end.Next != nil {
		t.Fatalf("forward continuation: %+v %v", end, err)
	}
	latest, err := sequence.ReadLatest(ctx, 2)
	if err != nil || !slices.Equal(positions(latest), []events.SequenceNumber{2, 1}) || latest.Next == nil || *latest.Next != events.First {
		t.Fatalf("latest page should continue at zero: %+v %v", latest, err)
	}
	end, err = sequence.ReadPage(ctx, eventsequences.BackwardPage(latest.Next, 2, eventsequences.PageFilter{}))
	if err != nil || !slices.Equal(positions(end), []events.SequenceNumber{0}) || end.Next != nil {
		t.Fatalf("backward continuation at zero: %+v %v", end, err)
	}
}
