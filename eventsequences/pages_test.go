// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package eventsequences_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/contracts/sequences"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"github.com/cratis/chronicle.go/internal/wire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestReadPageMapsWindowAndContinuation(t *testing.T) {
	filter := eventsequences.PageFilter{ScopeFilter: eventsequences.ScopeFilter{
		SourceID: new(events.SourceID("source")), SourceType: new(events.SourceType("source-type")),
		StreamType: new(events.StreamType("stream-type")), StreamID: new(events.StreamID("stream")),
		EventTypes: []events.TypeRef{{ID: "opened", Generation: 2}, {ID: "changed", Generation: 1}},
	}, Tags: []events.Tag{"red", "blue"}}
	for _, tc := range []struct {
		name        string
		from, until uint64
		backward    bool
		positions   []events.SequenceNumber
		next        *events.SequenceNumber
		read        func(context.Context, *eventsequences.Sequence) (eventsequences.Page, error)
	}{
		{"forward", 1, 9, false, []events.SequenceNumber{1, 3}, new(events.SequenceNumber(4)), func(ctx context.Context, s *eventsequences.Sequence) (eventsequences.Page, error) {
			request := eventsequences.ForwardPage(new(events.SequenceNumber(1)), 2, filter)
			request.Until = new(events.SequenceNumber(9))
			return s.ReadPage(ctx, request)
		}},
		{"backward", 8, 2, true, []events.SequenceNumber{8, 2}, nil, func(ctx context.Context, s *eventsequences.Sequence) (eventsequences.Page, error) {
			request := eventsequences.BackwardPage(new(events.SequenceNumber(8)), 2, filter)
			request.Until = new(events.SequenceNumber(2))
			return s.ReadPage(ctx, request)
		}},
		{"latest", 0, 0, true, []events.SequenceNumber{2, 1}, new(events.First), func(ctx context.Context, s *eventsequences.Sequence) (eventsequences.Page, error) {
			return s.ReadLatest(ctx, 2, filter)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sequence, calls := sequenceFixture(t, map[string]rpcHandler{"Page": func(_ context.Context, input any) (any, error) {
				request := input.(*sequences.PageRequest)
				if request.EventStore != "store" || request.Namespace != "tenant" || request.EventSequenceId != "event-log" ||
					request.From != tc.from || request.Until != tc.until || request.Count != 2 || request.Backward != tc.backward ||
					request.EventSourceId != "source" || request.EventSourceType != "source-type" || request.EventStreamType != "stream-type" ||
					request.EventStreamId != "stream" || request.EventTypeIds != "changed,opened" || request.Tags != "red,blue" {
					t.Errorf("wrong page request: %v", request)
				}
				data := &sequences.EventSequencePageResponse{}
				for _, position := range tc.positions {
					data.Events = append(data.Events, readEvent("source", uint64(position)))
				}
				if tc.next != nil {
					data.Next = uint64(*tc.next)
					if *tc.next == events.First {
						if err := wire.PresentZero(data, "Next"); err != nil {
							return nil, err
						}
					}
				}
				return &sequences.QueryResult_EventSequencePageResponse{IsAuthorized: true, Data: data}, nil
			}})
			page, err := tc.read(testContext(t), sequence)
			if err != nil {
				t.Fatal(err)
			}
			var positions []events.SequenceNumber
			for _, event := range page.Events {
				positions = append(positions, event.Context.SequenceNumber)
				if event.Context.Namespace != "tenant" || event.Context.SourceID != "source" || string(event.Content) != `{"value":"loaded"}` {
					t.Errorf("event did not retain its scope or content: %+v", event)
				}
			}
			if !slices.Equal(positions, tc.positions) || calls.Load() != 1 {
				t.Errorf("read positions %v with %d RPCs; want %v with 1 RPC", positions, calls.Load(), tc.positions)
			}
			if (page.Next == nil) != (tc.next == nil) || (page.Next != nil && *page.Next != *tc.next) {
				t.Errorf("continuation does not match the kernel response: %+v", page)
			}
		})
	}
}

func TestPageRejectsInvalidInputsWithoutCallingKernel(t *testing.T) {
	sequence, calls := sequenceFixture(t, nil)
	ctx := testContext(t)
	for name, request := range map[string]eventsequences.PageRequest{
		"negative count": {Count: -1},
		"zero count":     {},
		"oversized":      {Count: 1001},
		"reserved start": {Count: 1, From: new(events.Unavailable)},
		"reserved stop":  {Count: 1, Until: new(events.BeforeFirst)},
		"invalid type":   {Count: 1, Filter: eventsequences.PageFilter{ScopeFilter: eventsequences.ScopeFilter{EventTypes: []events.TypeRef{{ID: "opened"}}}}},
		"ambiguous tag":  {Count: 1, Filter: eventsequences.PageFilter{Tags: []events.Tag{"red,blue"}}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := sequence.ReadPage(ctx, request); !errors.Is(err, chronicle.ErrInvalidConfiguration) {
				t.Errorf("expected invalid configuration, got %v", err)
			}
		})
	}
	if _, err := sequence.ReadLatest(ctx, 1, eventsequences.PageFilter{}, eventsequences.PageFilter{}); !errors.Is(err, chronicle.ErrInvalidConfiguration) {
		t.Errorf("expected multiple latest filters to fail, got %v", err)
	}
	if calls.Load() != 0 {
		t.Errorf("invalid inputs caused %d RPCs", calls.Load())
	}
}

func TestReadPageOnKernelWithoutPaging(t *testing.T) {
	sequence, calls := sequenceFixture(t, nil)
	_, err := sequence.ReadLatest(testContext(t), 1000)
	if !errors.Is(err, chronicle.ErrUnsupported) || status.Code(err) != codes.Unimplemented || calls.Load() != 1 {
		t.Fatalf("want unsupported Unimplemented after one RPC, got %v after %d RPCs", err, calls.Load())
	}
}

func TestReadPageFailureDoesNotReturnPartialEvents(t *testing.T) {
	for name, tc := range map[string]struct {
		response *sequences.QueryResult_EventSequencePageResponse
		matches  func(error) bool
	}{
		"denied": {&sequences.QueryResult_EventSequencePageResponse{}, func(err error) bool {
			var failure *wire.EnvelopeError
			return errors.As(err, &failure) && !failure.Authorized
		}},
		"missing": {&sequences.QueryResult_EventSequencePageResponse{IsAuthorized: true}, func(err error) bool { return errors.Is(err, chronicle.ErrProtocol) }},
		"bad event": {&sequences.QueryResult_EventSequencePageResponse{IsAuthorized: true, Data: &sequences.EventSequencePageResponse{Events: []*sequences.AppendedEventResponse{
			readEvent("source", 0), {},
		}}}, func(err error) bool { return errors.Is(err, chronicle.ErrProtocol) }},
	} {
		t.Run(name, func(t *testing.T) {
			sequence, _ := sequenceFixture(t, map[string]rpcHandler{"Page": func(context.Context, any) (any, error) { return tc.response, nil }})
			page, err := sequence.ReadPage(testContext(t), eventsequences.PageRequest{Count: 2})
			if !tc.matches(err) || page.Events != nil || page.Next != nil {
				t.Fatalf("expected failed read without partial results, got %+v %v", page, err)
			}
		})
	}
}
