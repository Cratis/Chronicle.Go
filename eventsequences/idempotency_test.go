// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package eventsequences_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/contracts/sequences"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"github.com/cratis/chronicle.go/identities"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/internal/kernelcapability"
	"github.com/cratis/chronicle.go/metadata"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

var appendOnceKernel = &kernelcapability.Capabilities{IdempotentAppends: true}

func TestAppendOncePreservesAppendFieldsAndSelectsRPC(t *testing.T) {
	for _, tc := range []struct{ unkeyed, keyed string }{
		{"Append", "AppendOnce"}, {"AppendWithNamedTags", "AppendOnceWithNamedTags"},
	} {
		t.Run(tc.keyed, func(t *testing.T) {
			legacy, keyed := make(chan proto.Message, 3), make(chan proto.Message, 3)
			sequence, calls := scheduleFixture(t, appendOnceKernel, map[string]rpcHandler{
				tc.unkeyed: func(_ context.Context, request any) (any, error) {
					legacy <- request.(proto.Message)
					return &sequences.CommandResult_AppendResponse{IsAuthorized: true, Response: &sequences.AppendResponse{IsSuccess: true, ConcurrencyCheckPerformed: true}}, nil
				},
				tc.keyed: func(_ context.Context, request any) (any, error) {
					keyed <- request.(proto.Message)
					return onceResponse(&sequences.AppendOnceResponse{IsSuccess: true, SequenceNumber: 15, ConcurrencyCheckPerformed: true}), nil
				},
			})
			ctx, options := onceAppendInputs(t)
			if tc.unkeyed == "AppendWithNamedTags" {
				tag := events.NamedTag{Name: "group", Value: "north"}
				options = append(options, eventsequences.WithNamedTags(tag, tag))
			}
			unkeyed, err := sequence.Append(ctx, "s", opened{"x"}, options...)
			if err != nil || unkeyed.Disposition != eventsequences.Committed {
				t.Fatalf("unkeyed result = %+v, %v", unkeyed, err)
			}
			result, err := sequence.AppendOnce(ctx, "intent-1", "s", opened{"x"}, options...)
			if err != nil || result.Err() != nil || result.Outcome != eventsequences.OutcomeCommitted || result.Position == nil || *result.Position != 15 {
				t.Fatalf("keyed result = %+v, %v", result, err)
			}
			if calls() != 2 || len(legacy) != 1 || len(keyed) != 1 {
				t.Fatalf("unexpected RPCs: %d total; %s=%d, %s=%d", calls(), tc.unkeyed, len(legacy), tc.keyed, len(keyed))
			}
			original, once := <-legacy, <-keyed
			m := once.ProtoReflect()
			keyField := m.Descriptor().Fields().ByName("IdempotencyKey")
			if got := m.Get(keyField).String(); got != "intent-1" {
				t.Fatalf("key = %q", got)
			}
			// Field numbers differ across RPCs. Compare every populated field by name.
			m.Clear(keyField)
			encoded, err := protojson.Marshal(once)
			if err != nil {
				t.Fatal(err)
			}
			comparable := original.ProtoReflect().New().Interface()
			if err := protojson.Unmarshal(encoded, comparable); err != nil || !proto.Equal(original, comparable) {
				t.Fatalf("keyed append changed fields: got %v, want %v; %v", once, original, err)
			}
		})
	}
}

func onceAppendInputs(t *testing.T) (context.Context, []eventsequences.AppendOption) {
	t.Helper()
	when := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	correlation, err := metadata.ParseCorrelationID("00112233-4455-6677-8899-aabbccddeeff")
	if err != nil {
		t.Fatal(err)
	}
	ctx := metadata.WithIdentity(testContext(t), identities.Identity{Subject: "operator"})
	ctx = metadata.WithCausation(ctx, metadata.Causation{Type: "command", Occurred: when, Properties: map[string]string{"part": "one"}})
	return ctx, []eventsequences.AppendOption{
		eventsequences.WithCorrelation(correlation), eventsequences.WithOccurred(when), eventsequences.WithTags("static", "dynamic"), eventsequences.WithSubject("subject"),
		eventsequences.WithRoute(eventsequences.Route{SourceType: "orders", StreamType: "audit", StreamID: "stream-1"}), eventsequences.WithEventSource("orders"),
		eventsequences.WithScope(eventsequences.Scope{Expectation: eventsequences.Exact(7)}),
	}
}

func onceResponse(response *sequences.AppendOnceResponse) *sequences.CommandResult_AppendOnceResponse {
	return &sequences.CommandResult_AppendOnceResponse{IsAuthorized: true, Response: response}
}

func TestAppendOnceReportsOriginalPosition(t *testing.T) {
	for _, tc := range []struct {
		wire sequences.AppendOutcome
		want eventsequences.AppendOutcome
	}{
		{sequences.AppendOutcome_AlreadyAppended, eventsequences.OutcomeAlreadyAppended},
		{sequences.AppendOutcome_AlreadyAppendedAfterErasure, eventsequences.OutcomeAlreadyAppendedAfterErasure},
	} {
		t.Run(tc.wire.String(), func(t *testing.T) {
			sequence, calls := scheduleFixture(t, appendOnceKernel, map[string]rpcHandler{
				"AppendOnce": func(context.Context, any) (any, error) {
					return onceResponse(&sequences.AppendOnceResponse{IsSuccess: true, Outcome: tc.wire, SequenceNumber: 3}), nil
				},
			})
			var notifications []eventsequences.AppendNotification
			defer sequence.OnAppend(func(n eventsequences.AppendNotification) { notifications = append(notifications, n) })()
			res, err := sequence.AppendOnce(testContext(t), "key", "s", opened{}, eventsequences.WithScope(eventsequences.Scope{Expectation: eventsequences.NoMatchingEvent()}))
			if err != nil || res.Err() != nil || res.Outcome != tc.want || res.Disposition != eventsequences.Committed || res.Position == nil || *res.Position != 3 || calls() != 1 {
				t.Fatalf("replay = %+v, %v; calls=%d", res, err, calls())
			}
			if len(notifications) != 1 || notifications[0].Err != nil || notifications[0].Result.Disposition != eventsequences.Committed ||
				len(notifications[0].Result.Positions) != 1 || notifications[0].Result.Positions[0] != *res.Position {
				t.Fatalf("notifications for replay = %+v", notifications)
			}
		})
	}
}

func TestAppendOncePreservesRefusalDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		code string
		want error
	}{
		{"IdempotencyKeyConflict", eventsequences.ErrIdempotencyKeyConflict},
		{"IdempotencyKeyUnsettled", eventsequences.ErrIdempotencyKeyUnsettled},
		{"IdempotencyKeyUnverifiable", eventsequences.ErrIdempotencyKeyUnverifiable},
		{"IdempotencyFingerprintUnsupported", nil},
		{"IdempotencyKeyRepeatedInBatch", nil},
		{"IdempotencyKeyConflictFutureCode", nil},
	} {
		t.Run(tc.code, func(t *testing.T) {
			diagnostic := eventsequences.AppendError(tc.code + ": Original diagnostic.")
			sequence, _ := scheduleFixture(t, appendOnceKernel, map[string]rpcHandler{
				"AppendOnce": func(context.Context, any) (any, error) {
					return onceResponse(&sequences.AppendOnceResponse{HasErrors: true, Errors: []string{string(diagnostic)}}), nil
				},
			})
			res, err := sequence.AppendOnce(testContext(t), "key", "s", opened{}, eventsequences.WithScope(eventsequences.Scope{Expectation: eventsequences.NoCheck()}))
			if len(res.Errors) != 1 || res.Errors[0] != diagnostic || !errors.Is(res.Err(), diagnostic) || res.Position != nil {
				t.Fatalf("lost refusal diagnostic: %+v, %v", res, err)
			}
			if tc.code == "IdempotencyKeyConflictFutureCode" {
				var unknown *eventsequences.OutcomeUnknownError
				if res.Disposition != eventsequences.Unknown || !errors.As(err, &unknown) || errors.Is(res.Err(), eventsequences.ErrIdempotencyKeyConflict) {
					t.Fatalf("future code gained known semantics: %+v, %v", res, err)
				}
			} else if res.Disposition != eventsequences.Rejected || err != nil || (tc.want != nil && !errors.Is(res.Err(), tc.want)) {
				t.Fatalf("known refusal = %+v, %v; promoted: %v", res, err, res.Err())
			}
		})
	}
}

func TestAppendOnceRejectsSuccessWithIdempotencyConflicts(t *testing.T) {
	sequence, _ := scheduleFixture(t, appendOnceKernel, map[string]rpcHandler{
		"AppendOnce": func(context.Context, any) (any, error) {
			return onceResponse(&sequences.AppendOnceResponse{
				IsSuccess: true, SequenceNumber: 15,
				IdempotencyConflicts: []*sequences.IdempotencyKeyConflict{{Key: "key", ExistingSequenceNumber: 3}},
			}), nil
		},
	})
	result, err := sequence.AppendOnce(testContext(t), "key", "s", opened{}, eventsequences.WithScope(eventsequences.Scope{Expectation: eventsequences.NoCheck()}))
	var unknown *eventsequences.OutcomeUnknownError
	if !errors.As(err, &unknown) || !errors.Is(err, chronicle.ErrProtocol) {
		t.Fatalf("conflicting success error = %v", err)
	}
	if result.Disposition != eventsequences.Unknown || result.Position != nil {
		t.Fatalf("conflicting success result = %+v", result)
	}
}

func TestAppendOnceSendsKernelValidKeysUnchanged(t *testing.T) {
	for _, tc := range []struct{ name, key string }{
		{"multibyte", strings.Repeat("é", 257)},
		{"surrounding spaces", " padded "},
		{"512 UTF-16 units", strings.Repeat("🙂", 256)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sequence, calls := scheduleFixture(t, appendOnceKernel, map[string]rpcHandler{
				"AppendOnce": func(_ context.Context, request any) (any, error) {
					if key := request.(*sequences.AppendOnceRequest).GetIdempotencyKey(); key != tc.key {
						t.Errorf("dispatched key = %q, want %q", key, tc.key)
					}
					return onceResponse(&sequences.AppendOnceResponse{IsSuccess: true, Outcome: sequences.AppendOutcome_AlreadyAppended, SequenceNumber: 3}), nil
				},
			})
			result, err := sequence.AppendOnce(testContext(t), eventsequences.IdempotencyKey(tc.key), "s", opened{}, eventsequences.WithScope(eventsequences.Scope{Expectation: eventsequences.NoCheck()}))
			if err != nil || calls() != 1 {
				t.Fatalf("replay error = %v; calls=%d", err, calls())
			}
			if result.Outcome != eventsequences.OutcomeAlreadyAppended {
				t.Fatalf("replay outcome = %v", result.Outcome)
			}
			if result.Position == nil || *result.Position != 3 {
				t.Fatalf("replay did not return the original position: %+v", result)
			}
		})
	}
}

func TestIdempotencyRejectsInvalidKeysBeforeIO(t *testing.T) {
	for _, tc := range []struct{ name, key string }{
		{"empty", ""}, {"blank", " \t\u0085"}, {"over 512 UTF-16 units", strings.Repeat("🙂", 256) + "x"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sequence, calls := scheduleFixture(t, appendOnceKernel, nil)
			_, err := sequence.AppendOnce(testContext(t), eventsequences.IdempotencyKey(tc.key), "s", opened{})
			if !errors.Is(err, faults.ErrInvalidConfiguration) || calls() != 0 {
				t.Fatalf("invalid key was not refused locally: err=%v calls=%d", err, calls())
			}
		})
	}
}

func TestIdempotencyRequiresAdvertisedSupport(t *testing.T) {
	for _, tc := range []struct {
		name   string
		kernel *kernelcapability.Capabilities
		calls  int
	}{
		{"unknown", nil, 0}, {"absent", &kernelcapability.Capabilities{}, 0}, {"RPC missing despite advertisement", appendOnceKernel, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sequence, calls := scheduleFixture(t, tc.kernel, map[string]rpcHandler{"AppendOnce": func(context.Context, any) (any, error) {
				return nil, status.Error(codes.Unimplemented, "not available")
			}})
			key := eventsequences.IdempotencyKey(strings.Repeat("é", 256))
			var options []eventsequences.AppendOption
			if tc.calls > 0 {
				options = append(options, eventsequences.WithScope(eventsequences.Scope{Expectation: eventsequences.NoCheck()}))
			}
			_, err := sequence.AppendOnce(testContext(t), key, "s", opened{}, options...)
			var unknown *eventsequences.OutcomeUnknownError
			if !errors.Is(err, faults.ErrUnsupported) || errors.As(err, &unknown) || calls() != tc.calls {
				t.Fatalf("unsupported append was not refused: err=%v calls=%d", err, calls())
			}
		})
	}
}

func ExampleSequence_AppendOnce() {
	appendCustomer := func(ctx context.Context, log *eventsequences.Sequence) error {
		// CustomerRegistered must be registered before appending.
		type CustomerRegistered struct{ Name string }
		result, err := log.AppendOnce(ctx, "request-27491", "customer-42", CustomerRegistered{Name: "Ada"})
		if err != nil {
			return err
		}
		return result.Err()
	}
	_ = appendCustomer // Call with the application's registered event log.
}
