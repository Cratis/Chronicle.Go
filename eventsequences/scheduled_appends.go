// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package eventsequences

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/cratis/chronicle.go/contracts/sequences"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/internal/kernelcapability"
	"github.com/cratis/chronicle.go/internal/wire"
)

// ScheduleStatus is the outcome of scheduling an append.
type ScheduleStatus string

// The outcomes of scheduling an append.
const (
	// Scheduled means a new schedule, or a new revision that replaced a pending one.
	Scheduled ScheduleStatus = "scheduled"
	// AlreadyScheduled means the same content is already pending for the key; nothing changed.
	AlreadyScheduled ScheduleStatus = "already-scheduled"
	// ScheduleDelivering means the key is being delivered right now and cannot be replaced. Check GetScheduledAppend before retrying: once delivery finishes, a retry starts a new revision and can append the event again.
	ScheduleDelivering ScheduleStatus = "delivering"
	// ScheduleRejected means the event cannot be scheduled. See ScheduleResult.Errors.
	ScheduleRejected ScheduleStatus = "rejected"
)

// CancelStatus is the outcome of cancelling a scheduled append.
type CancelStatus string

// The outcomes of cancelling a scheduled append.
const (
	// Cancelled means the pending schedule was cancelled and its event will never be appended.
	Cancelled CancelStatus = "cancelled"
	// CancelNotFound means there is no schedule for the key.
	CancelNotFound CancelStatus = "not-found"
	// CancelDelivered means the event is already in the event sequence, so the schedule cannot be cancelled.
	CancelDelivered CancelStatus = "delivered"
	// CancelDelivering means the schedule is being delivered right now; it is too late to cancel it.
	CancelDelivering CancelStatus = "delivering"
	// CancelFailed means delivery was refused until its attempts ran out.
	CancelFailed CancelStatus = "failed"
	// AlreadyCancelled means the schedule was already cancelled.
	AlreadyCancelled CancelStatus = "already-cancelled"
)

// ScheduleState is the state of a scheduled append.
type ScheduleState string

// The states of a scheduled append.
const (
	// SchedulePending is waiting for its due time. Only a pending schedule can be replaced or cancelled.
	SchedulePending ScheduleState = "pending"
	// ScheduleInDelivery means the kernel is appending the event.
	ScheduleInDelivery ScheduleState = "delivering"
	// ScheduleDelivered means the event was appended.
	ScheduleDelivered ScheduleState = "delivered"
	// ScheduleCancelled means it was cancelled before it was delivered; the event was never appended.
	ScheduleCancelled ScheduleState = "cancelled"
	// ScheduleFailed means delivery was refused until its attempts ran out. Scheduling the key again replaces it.
	ScheduleFailed ScheduleState = "failed"
)

// ScheduleResult is the result of scheduling an append.
type ScheduleResult struct {
	// Status is the outcome.
	Status ScheduleStatus
	// Revision is the revision now stored for the key. Zero when the append was rejected.
	Revision int64
	// Errors says why the append was rejected, when it was.
	Errors []string
}

// IsScheduled reports whether the event will be appended when it is due: scheduled now, or already.
func (r ScheduleResult) IsScheduled() bool {
	return r.Status == Scheduled || r.Status == AlreadyScheduled
}

// CancelResult is the result of cancelling a scheduled append.
type CancelResult struct {
	// Status is the outcome.
	Status CancelStatus
}

// IsCancelled reports whether the schedule is guaranteed never to append its event: cancelled now or earlier.
func (r CancelResult) IsCancelled() bool {
	return r.Status == Cancelled || r.Status == AlreadyCancelled
}

// ScheduledAppend is the state of a scheduled append.
type ScheduledAppend struct {
	// Key is the key of the schedule.
	Key string
	// Revision is the revision of the key; it increases each time the key is scheduled again.
	Revision int64
	// SourceID is the event source the event is appended to.
	SourceID events.SourceID
	// EventType is the event type, as its identifier and generation.
	EventType string
	// Due is when the event is due to be appended.
	Due time.Time
	// State is the state.
	State ScheduleState
	// ScheduledAt is when this revision was scheduled.
	ScheduledAt time.Time
	// Attempts is the number of deliveries that were refused.
	Attempts int32
	// NextAttempt is when delivery is tried next, while it is pending. Zero otherwise.
	NextAttempt time.Time
	// EndedAt is when it was delivered, cancelled or failed. Zero otherwise.
	EndedAt time.Time
	// SequenceNumber is the sequence number the event got, once delivered. Only meaningful when State is ScheduleDelivered.
	SequenceNumber events.SequenceNumber
	// LastError is the most recent refusal.
	LastError string
}

// ScheduledAppendsQuery narrows the scheduled appends a query returns.
type ScheduledAppendsQuery struct {
	// SourceID selects only the schedules of this event source when set.
	SourceID events.SourceID
	// State selects only the schedules in this state when set.
	State ScheduleState
	// Limit is the most schedules to return. Zero means the default of 100; at most 1000.
	Limit int32
}

// ScheduleAppend schedules an event to be appended when it is due. Chronicle stores the
// intent durably and appends the event itself, so no timer, poller or cron job is needed
// and nothing is lost when the application restarts or runs on several instances.
//
// The key names the intent and is unique in the event sequence; choose it from the
// business meaning, such as "trial:vessel-1". Scheduling a pending key replaces it
// unless the content and due time match (AlreadyScheduled). Scheduling a key whose
// earlier schedule ended starts a new revision.
//
// A schedule is stored intent, not a future event: nothing takes a sequence number or
// reaches an observer until the event is due. The event is then appended once, as the
// identity that scheduled it, however delivery repeats. It is held until it is due, so an
// event type with personal or protected data is rejected. Without WithOccurred the event
// occurred when it was due.
//
// The event is prepared exactly as for Append, so WithRoute, WithEventSource,
// WithSubject, WithTags, WithNamedTags, WithOccurred and WithCorrelation apply. No
// concurrency scope is sent: a schedule reads nothing when it is delivered, so WithScope
// is refused with ErrInvalidConfiguration. A rejected event is a result with status
// ScheduleRejected and its Errors, not an error. Chronicle 19.244.0 or later is
// required; an older kernel fails the call with ErrUnsupported before anything is sent.
// After an OutcomeUnknownError, retrying with the same key, content and due time is
// safe only while the schedule is pending. If it may have been delivered, check
// GetScheduledAppend and the event stream if needed before retrying.
func (s *Sequence) ScheduleAppend(ctx context.Context, key string, due time.Time, source events.SourceID, event any, options ...AppendOption) (ScheduleResult, error) {
	if err := ctx.Err(); err != nil {
		return ScheduleResult{}, err
	}
	if strings.TrimSpace(key) == "" || strings.TrimSpace(string(source)) == "" || s.id == "" {
		return ScheduleResult{}, fmt.Errorf("%w: key, source and sequence are required", faults.ErrInvalidConfiguration)
	}
	if due.IsZero() {
		return ScheduleResult{}, fmt.Errorf("%w: a due time is required", faults.ErrInvalidConfiguration)
	}
	config, err := singleAppendConfig(options)
	if err != nil {
		return ScheduleResult{}, err
	}
	if config.scope != nil {
		return ScheduleResult{}, fmt.Errorf("%w: a schedule sends no concurrency scope", faults.ErrInvalidConfiguration)
	}
	deferAdmission := s.hasDynamicTags(ctx)
	if err := s.precheckAppend(ctx, kernelcapability.NeedScheduledAppends, !deferAdmission); err != nil {
		return ScheduleResult{}, err
	}
	batch, err := s.snapshotBatch(ctx, []Entry{{Source: source, Event: event, Route: config.route, EventSource: config.eventSource, Subject: config.subject, Occurred: config.occurred, Tags: config.tags, NamedTags: config.named}}, batchConfig{correlation: config.correlation, correlationSet: config.correlationSet})
	if err != nil {
		return ScheduleResult{}, err
	}
	if err := s.precheckAppend(ctx, kernelcapability.NeedScheduledAppends, deferAdmission); err != nil {
		return ScheduleResult{}, err
	}
	ctx = batch.audit.Context(ctx)
	prepared := batch.request.Events[0]
	request := singleRequest(batch.request, prepared)
	if err := ctx.Err(); err != nil {
		return ScheduleResult{}, err
	}
	envelope, err := s.service.ScheduleAppend(kernelcapability.With(ctx, kernelcapability.NeedScheduledAppends), &sequences.ScheduleAppendRequest{
		EventStore: request.EventStore, Namespace: request.Namespace, EventSequenceId: request.EventSequenceId,
		Key: key, Due: &sequences.SerializableDateTimeOffset{Value: wire.DateTimeOffset(due)},
		EventSourceId: request.EventSourceId, EventSourceType: request.EventSourceType, EventStreamType: request.EventStreamType, EventStreamId: request.EventStreamId,
		EventType: request.EventType, Content: request.Content, NamedTags: batch.named[0],
		CorrelationId: request.CorrelationId, Tags: request.Tags, Occurred: request.Occurred, Subject: request.Subject,
		Causation: request.Causation, CausedBy: request.CausedBy, EventSource: request.EventSource,
	})
	if err != nil {
		return ScheduleResult{}, scheduleDispatchFailure(err)
	}
	if err := wire.CheckEnvelope(envelope); err != nil {
		return ScheduleResult{}, &OutcomeUnknownError{Cause: err}
	}
	if err := wire.RequireMessage(envelope, "Response"); err != nil {
		return ScheduleResult{}, &OutcomeUnknownError{Cause: err}
	}
	status, ok := scheduleStatuses[envelope.Response.Status]
	if !ok {
		return ScheduleResult{}, &OutcomeUnknownError{Cause: fmt.Errorf("%w: unknown schedule status %d", faults.ErrProtocol, envelope.Response.Status)}
	}
	return ScheduleResult{Status: status, Revision: envelope.Response.Revision, Errors: append([]string(nil), envelope.Response.Errors...)}, nil
}

// CancelScheduledAppend cancels a scheduled append that is still pending, so its event
// is never appended. A cancel and the delivery cannot both win: whichever Chronicle
// commits first decides. A schedule that is already being delivered, or was delivered,
// is not cancelled, and the result's Status says which. Use CancelResult.IsCancelled to
// ask whether the event is guaranteed never to be appended. Cancelling is idempotent: a
// second call reports AlreadyCancelled. Chronicle 19.244.0 or later is required.
func (s *Sequence) CancelScheduledAppend(ctx context.Context, key string) (CancelResult, error) {
	if err := ctx.Err(); err != nil {
		return CancelResult{}, err
	}
	if strings.TrimSpace(key) == "" || s.id == "" {
		return CancelResult{}, fmt.Errorf("%w: key and sequence are required", faults.ErrInvalidConfiguration)
	}
	if err := kernelcapability.Precheck(ctx, s.conn, kernelcapability.NeedScheduledAppends); err != nil {
		return CancelResult{}, err
	}
	envelope, err := s.service.CancelScheduledAppend(kernelcapability.With(ctx, kernelcapability.NeedScheduledAppends), &sequences.CancelScheduledAppendRequest{
		EventStore: string(s.store), Namespace: string(s.namespace), EventSequenceId: string(s.id), Key: key,
	})
	if err != nil {
		return CancelResult{}, scheduleDispatchFailure(err)
	}
	if err := wire.CheckEnvelope(envelope); err != nil {
		return CancelResult{}, &OutcomeUnknownError{Cause: err}
	}
	if err := wire.RequireMessage(envelope, "Response"); err != nil {
		return CancelResult{}, &OutcomeUnknownError{Cause: err}
	}
	status, ok := cancelStatuses[envelope.Response.Status]
	if !ok {
		return CancelResult{}, &OutcomeUnknownError{Cause: fmt.Errorf("%w: unknown cancel status %d", faults.ErrProtocol, envelope.Response.Status)}
	}
	return CancelResult{Status: status}, nil
}

// GetScheduledAppend reads a scheduled append. The second result is false when the key
// has no schedule. Chronicle 19.244.0 or later is required.
func (s *Sequence) GetScheduledAppend(ctx context.Context, key string) (ScheduledAppend, bool, error) {
	if err := ctx.Err(); err != nil {
		return ScheduledAppend{}, false, err
	}
	if strings.TrimSpace(key) == "" || s.id == "" {
		return ScheduledAppend{}, false, fmt.Errorf("%w: key and sequence are required", faults.ErrInvalidConfiguration)
	}
	if err := kernelcapability.Precheck(ctx, s.conn, kernelcapability.NeedScheduledAppends); err != nil {
		return ScheduledAppend{}, false, err
	}
	envelope, err := s.service.GetScheduledAppend(kernelcapability.With(ctx, kernelcapability.NeedScheduledAppends), &sequences.GetScheduledAppendRequest{
		EventStore: string(s.store), Namespace: string(s.namespace), EventSequenceId: string(s.id), Key: key,
	})
	if err != nil {
		return ScheduledAppend{}, false, scheduleDispatchFailure(err)
	}
	if err := wire.CheckEnvelope(envelope); err != nil {
		return ScheduledAppend{}, false, err
	}
	if envelope.Data == nil {
		return ScheduledAppend{}, false, nil
	}
	schedule, err := scheduledAppendFromWire(envelope.Data)
	return schedule, err == nil, err
}

// GetScheduledAppends reads the scheduled appends of the event sequence, earliest due
// first, narrowed by the query. Chronicle 19.244.0 or later is required.
func (s *Sequence) GetScheduledAppends(ctx context.Context, query ScheduledAppendsQuery) ([]ScheduledAppend, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.id == "" {
		return nil, fmt.Errorf("%w: sequence is required", faults.ErrInvalidConfiguration)
	}
	filter := sequences.ScheduledAppendStateFilter_Any
	if query.State != "" {
		var ok bool
		if filter, ok = stateFilters[query.State]; !ok {
			return nil, fmt.Errorf("%w: unknown schedule state %q", faults.ErrInvalidConfiguration, query.State)
		}
	}
	if query.Limit < 0 {
		return nil, fmt.Errorf("%w: limit cannot be negative", faults.ErrInvalidConfiguration)
	}
	if err := kernelcapability.Precheck(ctx, s.conn, kernelcapability.NeedScheduledAppends); err != nil {
		return nil, err
	}
	envelope, err := s.service.GetScheduledAppends(kernelcapability.With(ctx, kernelcapability.NeedScheduledAppends), &sequences.GetScheduledAppendsRequest{
		EventStore: string(s.store), Namespace: string(s.namespace), EventSequenceId: string(s.id),
		EventSourceId: string(query.SourceID), State: filter, Limit: query.Limit,
	})
	if err != nil {
		return nil, scheduleDispatchFailure(err)
	}
	if err := wire.CheckEnvelope(envelope); err != nil {
		return nil, err
	}
	schedules := make([]ScheduledAppend, 0, len(envelope.Data))
	for _, item := range envelope.Data {
		schedule, err := scheduledAppendFromWire(item)
		if err != nil {
			return nil, err
		}
		schedules = append(schedules, schedule)
	}
	return schedules, nil
}

var scheduleStatuses = map[sequences.ScheduleAppendStatus]ScheduleStatus{
	sequences.ScheduleAppendStatus_Scheduled:                         Scheduled,
	sequences.ScheduleAppendStatus_AlreadyScheduled:                  AlreadyScheduled,
	sequences.ScheduleAppendStatus_SCHEDULE_APPEND_STATUS_Delivering: ScheduleDelivering,
	sequences.ScheduleAppendStatus_Rejected:                          ScheduleRejected,
}

var cancelStatuses = map[sequences.CancelScheduledAppendStatus]CancelStatus{
	sequences.CancelScheduledAppendStatus_CANCEL_SCHEDULED_APPEND_STATUS_Cancelled:  Cancelled,
	sequences.CancelScheduledAppendStatus_NotFound:                                  CancelNotFound,
	sequences.CancelScheduledAppendStatus_CANCEL_SCHEDULED_APPEND_STATUS_Delivered:  CancelDelivered,
	sequences.CancelScheduledAppendStatus_CANCEL_SCHEDULED_APPEND_STATUS_Delivering: CancelDelivering,
	sequences.CancelScheduledAppendStatus_CANCEL_SCHEDULED_APPEND_STATUS_Failed:     CancelFailed,
	sequences.CancelScheduledAppendStatus_AlreadyCancelled:                          AlreadyCancelled,
}

var scheduleStates = map[sequences.ScheduledAppendState]ScheduleState{
	sequences.ScheduledAppendState_SCHEDULED_APPEND_STATE_Pending:    SchedulePending,
	sequences.ScheduledAppendState_SCHEDULED_APPEND_STATE_Delivering: ScheduleInDelivery,
	sequences.ScheduledAppendState_SCHEDULED_APPEND_STATE_Delivered:  ScheduleDelivered,
	sequences.ScheduledAppendState_SCHEDULED_APPEND_STATE_Cancelled:  ScheduleCancelled,
	sequences.ScheduledAppendState_SCHEDULED_APPEND_STATE_Failed:     ScheduleFailed,
}

var stateFilters = map[ScheduleState]sequences.ScheduledAppendStateFilter{
	SchedulePending:    sequences.ScheduledAppendStateFilter_SCHEDULED_APPEND_STATE_FILTER_Pending,
	ScheduleInDelivery: sequences.ScheduledAppendStateFilter_SCHEDULED_APPEND_STATE_FILTER_Delivering,
	ScheduleDelivered:  sequences.ScheduledAppendStateFilter_SCHEDULED_APPEND_STATE_FILTER_Delivered,
	ScheduleCancelled:  sequences.ScheduledAppendStateFilter_SCHEDULED_APPEND_STATE_FILTER_Cancelled,
	ScheduleFailed:     sequences.ScheduledAppendStateFilter_SCHEDULED_APPEND_STATE_FILTER_Failed,
}

func scheduledAppendFromWire(item *sequences.ScheduledAppendSnapshotResponse) (ScheduledAppend, error) {
	if item == nil {
		return ScheduledAppend{}, faults.ErrProtocol
	}
	state, ok := scheduleStates[item.State]
	if !ok {
		return ScheduledAppend{}, fmt.Errorf("%w: unknown schedule state %d", faults.ErrProtocol, item.State)
	}
	schedule := ScheduledAppend{
		Key: item.Key, Revision: item.Revision, SourceID: events.SourceID(item.EventSourceId), EventType: item.EventType,
		Due: instant(item.Due), State: state, ScheduledAt: instant(item.ScheduledAt), Attempts: item.Attempts,
		NextAttempt: instant(item.NextAttempt), EndedAt: instant(item.EndedAt), LastError: item.LastError,
	}
	// The wire carries an absent sequence number as zero; only a delivered schedule has one.
	if state == ScheduleDelivered {
		schedule.SequenceNumber = events.SequenceNumber(item.SequenceNumber)
	}
	return schedule, nil
}

func instant(value *sequences.SerializableDateTimeOffset) time.Time {
	if value == nil || value.Value == "" {
		return time.Time{}
	}
	parsed, err := time.Parse(time.RFC3339Nano, value.Value)
	if err != nil {
		return time.Time{}
	}
	return parsed
}

// scheduleDispatchFailure keeps a refusal before dispatch bare and reports any failure
// after dispatch as an unknown outcome.
func scheduleDispatchFailure(err error) error {
	var local *faults.BeforeDispatch
	if errors.As(err, &local) {
		return local.Cause
	}
	return &OutcomeUnknownError{Cause: err}
}
