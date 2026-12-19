// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package eventsequences_test

import (
	"context"
	"errors"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	queries "github.com/cratis/chronicle.go/contracts/eventsequences"
	"github.com/cratis/chronicle.go/events"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestIsStreamCompletedQueriesThePair(t *testing.T) {
	for _, tc := range []struct {
		name       string
		streamType events.StreamType
		streamID   events.StreamID
		wantType   string
		wantID     string
		completed  bool
	}{
		{"completed pair", "Orders", "closed", "Orders", "closed", true},
		{"open pair", "Orders", "open", "Orders", "open", false},
		// Like the C# client, empty means All/Default rather than a refusal.
		{"empty type and id", "", "", "All", "Default", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var received *queries.IsStreamCompletedRequest
			sequence, calls := sequenceFixture(t, map[string]rpcHandler{"IsStreamCompleted": func(_ context.Context, request any) (any, error) {
				received = request.(*queries.IsStreamCompletedRequest)
				return &queries.QueryResult_Boolean{IsAuthorized: true, Data: tc.completed}, nil
			}})
			got, err := sequence.IsStreamCompleted(testContext(t), tc.streamType, tc.streamID)
			if err != nil || got != tc.completed || calls.Load() != 1 {
				t.Fatalf("got %v, %v after %d calls", got, err, calls.Load())
			}
			want := &queries.IsStreamCompletedRequest{EventStore: "store", Namespace: "tenant", EventSequenceId: "event-log", EventStreamType: tc.wantType, EventStreamId: tc.wantID}
			if !proto.Equal(received, want) {
				t.Fatalf("request %v, want %v", received, want)
			}
		})
	}
}

func TestIsStreamCompletedFailures(t *testing.T) {
	transport := status.Error(codes.Unavailable, "down")
	for _, tc := range []struct {
		name  string
		reply func() (any, error)
		check func(error) bool
	}{
		{"unauthorized", func() (any, error) { return &queries.QueryResult_Boolean{Data: true}, nil }, func(err error) bool {
			var envelope *chronicle.EnvelopeError
			return errors.As(err, &envelope)
		}},
		{"exception", func() (any, error) {
			return &queries.QueryResult_Boolean{IsAuthorized: true, Data: true, ExceptionMessages: []string{"boom"}}, nil
		}, func(err error) bool {
			var envelope *chronicle.EnvelopeError
			return errors.As(err, &envelope) && envelope.ExceptionMessages[0] == "boom"
		}},
		{"transport", func() (any, error) { return nil, transport }, func(err error) bool { return status.Code(err) == codes.Unavailable }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sequence, _ := sequenceFixture(t, map[string]rpcHandler{"IsStreamCompleted": func(context.Context, any) (any, error) { return tc.reply() }})
			got, err := sequence.IsStreamCompleted(testContext(t), "Orders", "closed")
			if got || err == nil || !tc.check(err) {
				t.Fatalf("got %v, %v", got, err)
			}
		})
	}
}

func TestIsStreamCompletedHonorsCancellationBeforeDispatch(t *testing.T) {
	sequence, calls := sequenceFixture(t, nil)
	ctx, cancel := context.WithCancel(testContext(t))
	cancel()
	if _, err := sequence.IsStreamCompleted(ctx, "Orders", "closed"); !errors.Is(err, context.Canceled) || calls.Load() != 0 {
		t.Fatalf("got %v after %d calls", err, calls.Load())
	}
}
