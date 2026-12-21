// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package eventsequences

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/cratis/chronicle.go/contracts/sequences"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/internal/kernelcapability"
	"github.com/cratis/chronicle.go/internal/wire"
	"github.com/cratis/chronicle.go/metadata"
)

// ScheduledEntry is an event to append when it is due, committed together with the
// entries of an AppendBatchWithSchedules or not at all.
type ScheduledEntry struct {
	// Key names the schedule and is unique in the event sequence. A pending schedule of
	// the same key is replaced; the same content again changes nothing.
	Key string
	// Due is when the event is appended. A time in the past is appended as soon as
	// Chronicle delivers it.
	Due time.Time
	// Entry is the event, prepared exactly as an entry of AppendBatch is: its Source is
	// the event source it is appended to. Imported-event fields and a concurrency scope
	// are not used, because a schedule reads nothing when it is delivered.
	Entry Entry
}

// ScheduledBatchResult is the result of AppendBatchWithSchedules. It adds the outcome of each
// schedule without changing BatchResult's layout.
type ScheduledBatchResult struct {
	// BatchResult is the append: its Disposition, positions, violations and errors. A refused event, a
	// refused schedule or a key being delivered is Rejected, with SchedulesRefused or SchedulesDelivering
	// among its Errors, and nothing was appended or scheduled.
	BatchResult
	// Schedules has one result per schedule, in the order they were given. Empty when the append was
	// not committed.
	Schedules []ScheduleResult
}

// AppendBatchWithSchedules appends entries and schedules appends in one commit: the
// events and the schedules exist together or not at all.
//
// Use it where a command records a fact and the moment it ends, such as TrialGranted with
// a scheduled TrialExpired. Two calls fail apart: scheduling first leaves a schedule for
// a trial that never started when the append is refused, and appending first leaves a
// trial that never ends when the process dies in between.
//
// A refused event (a constraint, a concurrency check), a refused schedule (an invalid
// key, an unregistered event type, personal or protected data) or a key that is being
// delivered right now refuses the whole call: the result is Rejected, its Errors start
// with SchedulesRefused or SchedulesDelivering (retry the latter) and nothing was
// appended or scheduled. A committed result's Schedules has one ScheduleResult per
// schedule, in order. At least one entry is required, and a key can appear once.
//
// Chronicle 19.245.0 or later is required; an older kernel fails the call with
// ErrUnsupported before anything is sent, and there is no fallback to two calls.
func (s *Sequence) AppendBatchWithSchedules(ctx context.Context, entries []Entry, schedules []ScheduledEntry, options ...BatchOption) (ScheduledBatchResult, error) {
	if err := ctx.Err(); err != nil {
		return ScheduledBatchResult{}, err
	}
	if len(entries) == 0 {
		return ScheduledBatchResult{}, fmt.Errorf("%w: an append that carries scheduled appends needs at least one entry", faults.ErrInvalidConfiguration)
	}
	if err := validateScheduledEntries(schedules); err != nil {
		return ScheduledBatchResult{}, err
	}
	config := batchConfig{correlation: metadata.Correlation(ctx)}
	for _, option := range options {
		if option == nil {
			return ScheduledBatchResult{}, fmt.Errorf("%w: nil batch option", faults.ErrInvalidConfiguration)
		}
		option(&config)
	}
	deferAdmission := s.hasDynamicTags(ctx)
	if err := s.precheckAppend(ctx, kernelcapability.NeedAppendWithSchedules, !deferAdmission); err != nil {
		return ScheduledBatchResult{}, err
	}
	batch, err := s.snapshotBatch(ctx, entries, config)
	if err != nil {
		return ScheduledBatchResult{}, err
	}
	scheduled, err := s.snapshotSchedules(ctx, schedules, config)
	if err != nil {
		return ScheduledBatchResult{}, err
	}
	batch.request.Schedules = scheduled
	if err := s.precheckAppend(ctx, kernelcapability.NeedAppendWithSchedules, deferAdmission); err != nil {
		return ScheduledBatchResult{}, err
	}
	origin, err := s.resolveAppendOrigin(ctx)
	if err != nil {
		return ScheduledBatchResult{BatchResult: BatchResult{Disposition: Rejected}}, err
	}
	ctx = batch.audit.Context(ctx)
	scopes, err := s.automaticBatchScopes(ctx, entries, config.scopes)
	if err != nil {
		return ScheduledBatchResult{}, err
	}
	batch, err = s.resolveBatch(ctx, batch, scopes)
	if err != nil {
		return ScheduledBatchResult{}, err
	}
	ctx = kernelcapability.With(ctx, kernelcapability.NeedAppendWithSchedules)
	if err := ctx.Err(); err != nil {
		return ScheduledBatchResult{}, err
	}
	response, err := sendBatch(ctx, batch, s.service)
	result, err := s.finishBatch(origin, batch, response, err)
	return ScheduledBatchResult{BatchResult: result, Schedules: committedSchedules(result, response)}, err
}

// committedSchedules reads what happened to each schedule from a committed append.
func committedSchedules(result BatchResult, response *sequences.CommandResult_AppendManyResponse) []ScheduleResult {
	if result.Disposition != Committed || response == nil || response.Response == nil {
		return nil
	}
	schedules := make([]ScheduleResult, 0, len(response.Response.Schedules))
	for _, schedule := range response.Response.Schedules {
		status, ok := scheduleStatuses[schedule.GetStatus()]
		if !ok {
			status = ScheduleRejected
		}
		schedules = append(schedules, ScheduleResult{Status: status, Revision: schedule.GetRevision(), Errors: append([]string(nil), schedule.GetErrors()...)})
	}
	return schedules
}

func validateScheduledEntries(schedules []ScheduledEntry) error {
	seen := make(map[string]struct{}, len(schedules))
	for _, schedule := range schedules {
		if strings.TrimSpace(schedule.Key) == "" || strings.TrimSpace(string(schedule.Entry.Source)) == "" {
			return fmt.Errorf("%w: a schedule needs a key and an event source", faults.ErrInvalidConfiguration)
		}
		if schedule.Due.IsZero() {
			return fmt.Errorf("%w: a schedule needs a due time", faults.ErrInvalidConfiguration)
		}
		if _, duplicate := seen[schedule.Key]; duplicate {
			return fmt.Errorf("%w: a key can be scheduled only once in an append", faults.ErrInvalidConfiguration)
		}
		seen[schedule.Key] = struct{}{}
	}
	return nil
}

// snapshotSchedules prepares every scheduled event as an entry of a batch is prepared,
// so routing, tags, subject, occurrence time and causation apply to it the same way.
func (s *Sequence) snapshotSchedules(ctx context.Context, schedules []ScheduledEntry, config batchConfig) ([]*sequences.ScheduledEvent, error) {
	if len(schedules) == 0 {
		return nil, nil
	}
	entries := make([]Entry, len(schedules))
	for i, schedule := range schedules {
		entries[i] = schedule.Entry
	}
	batch, err := s.snapshotBatch(ctx, entries, config)
	if err != nil {
		return nil, err
	}
	scheduled := make([]*sequences.ScheduledEvent, len(schedules))
	for i, schedule := range schedules {
		event := batch.request.Events[i]
		scheduled[i] = &sequences.ScheduledEvent{
			Key: schedule.Key,
			Due: &sequences.SerializableDateTimeOffset{Value: wire.DateTimeOffset(schedule.Due)},
			Event: &sequences.EventForEventSourceIdWithNamedTags{
				EventSourceId: event.EventSourceId, EventSourceType: event.EventSourceType, EventStreamType: event.EventStreamType, EventStreamId: event.EventStreamId,
				EventType: event.EventType, Content: event.Content, Tags: event.Tags, Occurred: event.Occurred, Subject: event.Subject,
				Causation: event.Causation, EventSource: event.EventSource, NamedTags: batch.named[i],
			},
		}
	}
	return scheduled, nil
}
