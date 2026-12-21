// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package eventsequences

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode/utf16"

	"github.com/cratis/chronicle.go/contracts/sequences"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/internal/kernelcapability"
	"github.com/cratis/chronicle.go/internal/wire"
)

// AppendOnceResult is the result of [Sequence.AppendOnce]. It distinguishes a
// new commit from a replay without changing AppendResult's layout.
type AppendOnceResult struct {
	// AppendResult carries the append disposition, position and diagnostics.
	AppendResult
	// Outcome distinguishes a new commit from an idempotent replay. Inspect only
	// when Disposition is Committed.
	Outcome AppendOutcome
}

// AppendOutcome distinguishes a new commit from recovery of an existing one.
type AppendOutcome int

const (
	// OutcomeCommitted indicates a new commit.
	OutcomeCommitted AppendOutcome = iota
	// OutcomeAlreadyAppended indicates an identical append already committed.
	OutcomeAlreadyAppended
	// OutcomeAlreadyAppendedAfterErasure indicates a verified retry after erasure;
	// it does not create an event or restore the erased data.
	OutcomeAlreadyAppendedAfterErasure
)

func (o AppendOutcome) String() string {
	switch o {
	case OutcomeCommitted:
		return "Committed"
	case OutcomeAlreadyAppended:
		return "AlreadyAppended"
	case OutcomeAlreadyAppendedAfterErasure:
		return "AlreadyAppendedAfterErasure"
	default:
		return fmt.Sprintf("AppendOutcome(%d)", o)
	}
}

var (
	// ErrIdempotencyKeyConflict means the key already identifies a different append.
	ErrIdempotencyKeyConflict = errors.New("chronicle: idempotency key conflict")
	// ErrIdempotencyKeyUnsettled means the kernel could not settle the key.
	ErrIdempotencyKeyUnsettled = errors.New("chronicle: idempotency key unsettled")
	// ErrIdempotencyKeyUnverifiable means the kernel could not compare against the existing append.
	ErrIdempotencyKeyUnverifiable = errors.New("chronicle: idempotency key unverifiable")
)

const maxAppendOnceKeyUnits = 512 // The kernel measures the length of a .NET string.

// AppendOnce serializes and persists one registered event at most once per key
// within this store, namespace and sequence. The kernel must advertise
// idempotent appends. An identical retry returns the original position without
// writing again. Use [Sequence.Append]'s options and error handling: a known
// domain refusal is reported in the result, and the SDK never retries writes.
func (s *Sequence) AppendOnce(ctx context.Context, key IdempotencyKey, source events.SourceID, event any, options ...AppendOption) (AppendOnceResult, error) {
	if err := ctx.Err(); err != nil {
		return AppendOnceResult{}, err
	}
	if !validAppendOnceKey(key) {
		return AppendOnceResult{}, fmt.Errorf("%w: idempotency key must be nonblank and at most %d UTF-16 code units", faults.ErrInvalidConfiguration, maxAppendOnceKeyUnits)
	}
	return s.appendSingle(ctx, key, source, event, options)
}

func validAppendOnceKey(key IdempotencyKey) bool {
	units := 0
	for _, r := range key {
		units += utf16.RuneLen(r)
		if units > maxAppendOnceKeyUnits {
			return false
		}
	}
	return strings.TrimSpace(string(key)) != ""
}

func (s *Sequence) admitAppendOnce(ctx context.Context, key IdempotencyKey, check bool) (context.Context, error) {
	if key == "" || !check {
		return ctx, nil
	}
	need := kernelcapability.NeedIdempotentAppends
	if err := kernelcapability.Precheck(ctx, s.conn, need); err != nil {
		return ctx, err
	}
	return kernelcapability.With(ctx, need), nil
}

// idempotencyRefusal classifies only the kernel's delimited codes, never prose.
// Some known no-write refusals have no dedicated public sentinel.
func idempotencyRefusal(diagnostic AppendError) (error, bool) {
	code, _, ok := strings.Cut(string(diagnostic), ":")
	if !ok {
		return nil, false
	}
	switch code {
	case "IdempotencyKeyConflict":
		return ErrIdempotencyKeyConflict, true
	case "IdempotencyKeyUnsettled":
		return ErrIdempotencyKeyUnsettled, true
	case "IdempotencyKeyUnverifiable":
		return ErrIdempotencyKeyUnverifiable, true
	case "IdempotencyFingerprintUnsupported", "IdempotencyKeyRepeatedInBatch":
		return nil, true
	default:
		return nil, false
	}
}

func (s *Sequence) sendAppendOnce(ctx context.Context, request *sequences.AppendRequest, key IdempotencyKey, named []*sequences.NamedTag) (*sequences.CommandResult_AppendOnceResponse, error) {
	if len(named) == 0 {
		return s.service.AppendOnce(ctx, &sequences.AppendOnceRequest{
			EventStore: request.EventStore, Namespace: request.Namespace, EventSequenceId: request.EventSequenceId,
			EventSourceId: request.EventSourceId, EventSourceType: request.EventSourceType, EventStreamType: request.EventStreamType, EventStreamId: request.EventStreamId,
			EventType: request.EventType, Content: request.Content, IdempotencyKey: string(key), CorrelationId: request.CorrelationId,
			Tags: request.Tags, Occurred: request.Occurred, Subject: request.Subject, Causation: request.Causation, CausedBy: request.CausedBy,
			ConcurrencyScope: request.ConcurrencyScope, EventSource: request.EventSource, ExpectedIncarnation: request.ExpectedIncarnation,
		})
	}
	tagged := namedRequest(request, named)
	return s.service.AppendOnceWithNamedTags(ctx, &sequences.AppendOnceWithNamedTagsRequest{
		EventStore: tagged.EventStore, Namespace: tagged.Namespace, EventSequenceId: tagged.EventSequenceId,
		EventSourceId: tagged.EventSourceId, EventSourceType: tagged.EventSourceType, EventStreamType: tagged.EventStreamType, EventStreamId: tagged.EventStreamId,
		EventType: tagged.EventType, Content: tagged.Content, IdempotencyKey: string(key), CorrelationId: tagged.CorrelationId,
		Tags: tagged.Tags, NamedTags: tagged.NamedTags, Occurred: tagged.Occurred, Subject: tagged.Subject, Causation: tagged.Causation, CausedBy: tagged.CausedBy,
		ConcurrencyScope: tagged.ConcurrencyScope, EventSource: tagged.EventSource, ExpectedIncarnation: tagged.ExpectedIncarnation,
	})
}

func (s *Sequence) appendOnceResult(reply *sequences.CommandResult_AppendOnceResponse, err error, ref events.TypeRef) (AppendOnceResult, bool, error) {
	if err != nil {
		err = wire.RPCError(err)
		if errors.Is(err, faults.ErrUnsupported) {
			return AppendOnceResult{}, false, err
		}
		result, sent, err := singleDispatchFailure(err)
		return AppendOnceResult{AppendResult: result}, sent, err
	}
	if err = wire.CheckEnvelope(reply); err != nil {
		result, sent, err := singleEnvelopeFailure(wire.Correlation(reply.GetCorrelationId()), err)
		return AppendOnceResult{AppendResult: result}, sent, err
	}
	if err = wire.RequireMessage(reply, "Response"); err != nil {
		return AppendOnceResult{}, true, &OutcomeUnknownError{Cause: err}
	}
	result, err := s.convertAppendOnce(reply.Response, ref)
	if err != nil {
		return AppendOnceResult{}, true, &OutcomeUnknownError{Cause: err}
	}
	return result, true, nil
}

func (s *Sequence) convertAppendOnce(response *sequences.AppendOnceResponse, ref events.TypeRef) (AppendOnceResult, error) {
	outcome := AppendOutcome(response.Outcome)
	if !outcome.valid(response.IsSuccess) {
		return AppendOnceResult{}, fmt.Errorf("%w: invalid keyed append outcome %d", faults.ErrProtocol, outcome)
	}
	if response.IsSuccess && len(response.IdempotencyConflicts) != 0 {
		return AppendOnceResult{}, fmt.Errorf("%w: keyed append succeeded with idempotency conflicts", faults.ErrProtocol)
	}
	// Copy the shared response fields to use the same validation, diagnostics,
	// and completion coordinates as an unkeyed append.
	result, err := s.result(&sequences.AppendResponse{
		CorrelationId: response.CorrelationId, SequenceNumber: response.SequenceNumber, IsSuccess: response.IsSuccess,
		HasConstraintViolations: response.HasConstraintViolations, HasConcurrencyViolations: response.HasConcurrencyViolations, HasErrors: response.HasErrors,
		ConstraintViolations: response.ConstraintViolations, ConcurrencyViolation: response.ConcurrencyViolation, Errors: response.Errors,
		ConcurrencyCheckPerformed: response.ConcurrencyCheckPerformed,
	}, ref)
	if err != nil {
		return AppendOnceResult{}, err
	}
	if result.Disposition == Unknown && onlyIdempotencyRefusals(result.Errors) {
		result.Disposition = Rejected
	}
	return AppendOnceResult{AppendResult: result, Outcome: outcome}, nil
}

func (o AppendOutcome) valid(success bool) bool {
	switch o {
	case OutcomeCommitted:
		return true
	case OutcomeAlreadyAppended, OutcomeAlreadyAppendedAfterErasure:
		return success
	default:
		return false
	}
}

func onlyIdempotencyRefusals(diagnostics []AppendError) bool {
	if len(diagnostics) == 0 {
		return false
	}
	for _, diagnostic := range diagnostics {
		if _, refused := idempotencyRefusal(diagnostic); !refused {
			return false
		}
	}
	return true
}
