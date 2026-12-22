// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package eventsequences_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cratis/chronicle.go/contracts/sequences"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/internal/kernelcapability"
	"github.com/cratis/chronicle.go/internal/outgoing"
	"google.golang.org/grpc"
)

func tagSequence(t *testing.T, id events.SequenceID, conn grpc.ClientConnInterface) *eventsequences.Sequence {
	t.Helper()
	definition, err := events.Define[opened](events.WithID("opened"))
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := events.NewCatalog(definition.Descriptor())
	if err != nil {
		t.Fatal(err)
	}
	seq, err := eventsequences.New("store", "tenant", id, catalog, conn)
	if err != nil {
		t.Fatal(err)
	}
	return seq
}

func TestPreparedAppendsFreezeNamedTagsInPrecedenceOrder(t *testing.T) {
	entry := events.NamedTag{Name: "region", Value: "entry"}
	call := events.NamedTag{Name: "region", Value: "call"}
	outer := events.NamedTag{Name: "region", Value: "outer"}
	inner := events.NamedTag{Name: "region", Value: "inner"}
	audience := events.NamedTag{Name: "audience", Value: "billing"}
	first := events.NamedTag{Name: "region", Value: "first"}
	second := events.NamedTag{Name: "region", Value: "second"}
	for _, id := range []events.SequenceID{events.EventLog, events.Outbox} {
		t.Run(string(id), func(t *testing.T) {
			calls := 0
			enricher := func(tag events.NamedTag) events.EventTagEnricher {
				return func(_ context.Context, data events.EventTagContext) ([]events.NamedTag, error) {
					calls++
					if data.EventStore != "store" || data.Sequence != id || data.Source != "source" || data.EventType.ID != "opened" || data.Event != (opened{"granted"}) || !slices.Equal(data.ExistingTags, []events.NamedTag{entry, call}) {
						t.Errorf("event context=%+v", data)
					}
					if len(data.ExistingTags) > 0 {
						data.ExistingTags[0] = outer
					}
					return []events.NamedTag{entry, first, tag}, nil
				}
			}
			conn := &enrichmentRouteConnection{config: outgoing.Config{TagEnrichers: []events.EventTagEnricher{enricher(first), enricher(second)}}}
			seq := tagSequence(t, id, conn)
			outerTags := []events.NamedTag{outer, audience}
			outerCtx := events.WithAmbientTags(t.Context(), outerTags...)
			outerTags[0] = first
			ctx := events.WithAmbientTags(outerCtx, call, inner, outer)
			batch, err := seq.PrepareBatch(ctx, []eventsequences.Entry{{Source: "source", Event: opened{"granted"}, NamedTags: []events.NamedTag{entry}}},
				eventsequences.WithBatchNamedTags(call, entry, call), eventsequences.WithScopes(eventsequences.LabeledScope{Label: "source", Scope: eventsequences.Scope{Expectation: eventsequences.NoCheck()}}))
			if err != nil {
				t.Fatal(err)
			}
			commitCtx := events.WithAmbientTags(t.Context(), events.NamedTag{Name: "region", Value: "commit"})
			result, err := seq.AppendPreparedBatch(commitCtx, batch)
			if err != nil || result.Disposition != eventsequences.Committed {
				t.Fatalf("result=%+v err=%v", result, err)
			}
			request, ok := conn.request.(*sequences.AppendManyForEventSourcesWithNamedTagsRequest)
			if !ok || len(request.GetEvents()) != 1 {
				t.Fatalf("expected a tagged event, got %T %v", conn.request, conn.request)
			}
			var got []events.NamedTag
			for _, tag := range request.Events[0].NamedTags {
				got = append(got, events.NamedTag{Name: tag.Name, Value: tag.Value})
			}
			want := []events.NamedTag{entry, call, outer}
			if id == events.Outbox {
				want = append(want, audience)
			}
			want = append(want, inner, first, second)
			if !slices.Equal(got, want) || calls != 2 {
				t.Fatalf("tags=%v want=%v callback calls=%d", got, want, calls)
			}
		})
	}
}

func TestAmbientTagsReachScheduledEventsInTheAtomicRequest(t *testing.T) {
	var got *sequences.AppendManyForEventSourcesWithNamedTagsRequest
	seq, _ := scheduleFixture(t, appendWithSchedulesKernel, map[string]rpcHandler{
		"TailSequenceNumber": tail,
		"AppendManyForEventSourcesWithNamedTags": func(ctx context.Context, request any) (any, error) {
			got = request.(*sequences.AppendManyForEventSourcesWithNamedTagsRequest)
			return manyOK(&sequences.ScheduleAppendResult{Status: sequences.ScheduleAppendStatus_Scheduled, Revision: 1})(ctx, request)
		},
	})
	entries, schedules := grantedAndExpiry("trial:vessel-1")
	ctx := events.WithAmbientTags(testContext(t), events.NamedTag{Name: "region", Value: "north"})
	result, err := seq.AppendBatchWithSchedules(ctx, entries, schedules)
	if err != nil || result.Disposition != eventsequences.Committed || len(got.GetEvents()) != 1 || len(got.GetSchedules()) != 1 {
		t.Fatalf("result=%+v err=%v request=%v", result, err, got)
	}
	for _, tags := range [][]*sequences.NamedTag{got.Events[0].NamedTags, got.Schedules[0].GetEvent().GetNamedTags()} {
		if len(tags) != 1 || tags[0].GetName() != "region" || tags[0].GetValue() != "north" {
			t.Fatalf("tags=%v", tags)
		}
	}
}

type tagAdmissionConnection struct {
	enrichmentRouteConnection
	admissions int
}

func (c *tagAdmissionConnection) KernelCapabilities(context.Context) (kernelcapability.Capabilities, error) {
	c.admissions++
	return kernelcapability.Capabilities{}, faults.ErrUnsupported
}

func TestTagPreparationFailuresStopBeforeCapabilityAdmissionOrRPC(t *testing.T) {
	entries, schedules := grantedAndExpiry("expiry")
	for route, appendEvent := range map[string]func(context.Context, *eventsequences.Sequence) error{
		"keyed append": func(ctx context.Context, seq *eventsequences.Sequence) error {
			_, err := seq.AppendOnce(ctx, "key", "source", opened{"granted"})
			return err
		},
		"schedule": func(ctx context.Context, seq *eventsequences.Sequence) error {
			_, err := seq.ScheduleAppend(ctx, "key", time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC), "source", opened{"granted"})
			return err
		},
		"atomic batch with schedules": func(ctx context.Context, seq *eventsequences.Sequence) error {
			_, err := seq.AppendBatchWithSchedules(ctx, entries, schedules)
			return err
		},
	} {
		for _, failure := range []string{"callback error", "invalid ambient tag", "invalid returned tag"} {
			t.Run(route+"/"+failure, func(t *testing.T) {
				ctx := t.Context()
				conn := &tagAdmissionConnection{}
				invalid := []events.NamedTag{{Name: " ", Value: "synthetic-sensitive-detail"}}
				switch failure {
				case "callback error":
					conn.config.TagEnrichers = []events.EventTagEnricher{func(context.Context, events.EventTagContext) ([]events.NamedTag, error) {
						return nil, errors.New("synthetic-sensitive-detail")
					}}
				case "invalid ambient tag":
					ctx = events.WithAmbientTags(ctx, invalid...)
				case "invalid returned tag":
					conn.config.TagEnrichers = []events.EventTagEnricher{func(context.Context, events.EventTagContext) ([]events.NamedTag, error) { return invalid, nil }}
				}
				err := appendEvent(ctx, tagSequence(t, events.EventLog, conn))
				if err == nil || conn.admissions != 0 || conn.request != nil {
					t.Fatalf("err=%v admissions=%d request=%v", err, conn.admissions, conn.request)
				}
				var callbackFailure *events.PreparationError
				if strings.Contains(err.Error(), "synthetic-sensitive-detail") ||
					(failure == "callback error" && !errors.As(err, &callbackFailure)) ||
					(failure != "callback error" && !errors.Is(err, faults.ErrInvalidConfiguration)) {
					t.Fatalf("expected a redacted preparation failure: %v", err)
				}
			})
		}
	}
}
