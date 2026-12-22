// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/cratis/chronicle.go/compliance"
	"github.com/cratis/chronicle.go/contracts/sequences"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"github.com/cratis/chronicle.go/identities"
	"github.com/cratis/chronicle.go/internal/wire"
	"github.com/cratis/chronicle.go/metadata"
	"github.com/cratis/chronicle.go/readmodels"
	"github.com/cratis/chronicle.go/reducers"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

const snapshotSource = "snapshot-source"

type snapshotSourceTransport struct {
	grpc.ClientConnInterface
	history []*sequences.AppendedEventResponse
}

func (s *snapshotSourceTransport) Invoke(_ context.Context, method string, args, reply any, _ ...grpc.CallOption) error {
	r, ok := args.(*sequences.ForEventSourceIdAndEventTypesRequest)
	if !ok || method != sequences.EventSequences_ForEventSourceIdAndEventTypes_FullMethodName || r.EventStore != "store" || r.Namespace != "tenant" || r.EventSequenceId != "event-log" || r.GetEventSourceId() != snapshotSource || r.EventTypeIds != "FoldChanged,FoldDeleted" {
		return errors.New("unexpected source history coordinates or filters")
	}
	proto.Merge(reply.(proto.Message), &sequences.QueryResult_IEnumerable_AppendedEventResponse{IsAuthorized: true, Data: s.history})
	return nil
}

func snapshotSourceEvent(correlation byte, position uint64, amount int, deleted bool) *sequences.AppendedEventResponse {
	e := collectionEvent(snapshotSource, position, amount, deleted)
	e.Context.CorrelationId = wire.Guid(metadata.CorrelationID{correlation})
	e.Context.Subject = "other-subject"
	e.Context.EventStreamId = "stream"
	e.Context.Tags = []string{"tag"}
	return e
}

func snapshotReducerFixture(t *testing.T, passive bool, transport *snapshotSourceTransport, handler func(context.Context, FoldChanged, *FoldTotal, events.Context) (*FoldTotal, error), changedOptions ...events.TypeOption) (*readmodels.Service, readmodels.Model[FoldTotal]) {
	t.Helper()
	r := NewRegistry()
	if len(changedOptions) == 0 {
		current, err := RegisterEvent[latestFoldChanged](r, events.WithID("FoldChanged"), events.WithGeneration(2))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := RegisterEventGeneration[FoldChanged](r, current, 1); err != nil {
			t.Fatal(err)
		}
	} else if _, err := RegisterEvent[FoldChanged](r, changedOptions...); err != nil {
		t.Fatal(err)
	}
	if _, err := RegisterEvent[FoldDeleted](r); err != nil {
		t.Fatal(err)
	}
	model, err := RegisterReadModel[FoldTotal](r, readmodels.WithProtection(compliance.Property("amount", compliance.Classification{PII: true})))
	if err != nil {
		t.Fatal(err)
	}
	var options []reducers.Option
	if passive {
		options = append(options, reducers.Passive())
	}
	if err = RegisterReducerHandlers(r, model, "fold", []reducers.Handler{
		reducers.On(handler),
		reducers.On(func(context.Context, FoldDeleted, *FoldTotal, events.Context) (*FoldTotal, error) { return nil, nil }),
	}, options...); err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(WithRegistry(r))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	store := &EventStore{storeOwner: &storeOwner{client: client, name: "store", namespace: "tenant", catalog: client.catalog}}
	store.log, err = eventsequences.New(store.name, store.namespace, events.EventLog, store.catalog, transport)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.initializeReadModels(); err != nil {
		t.Fatal(err)
	}
	return store.ReadModels(), model
}

func TestReducerSnapshotsGroupGloballyAndOwnIntermediateState(t *testing.T) {
	for _, tc := range []struct {
		name    string
		passive bool
	}{{"passive", true}, {"materialized", false}} {
		t.Run(tc.name, func(t *testing.T) {
			a := snapshotSourceEvent(1, 4, 1, false)
			laterA := snapshotSourceEvent(1, 90, 3, false)
			laterA.Context.Occurred.Value = "2026-02-01T00:00:00Z"
			transport := &snapshotSourceTransport{history: []*sequences.AppendedEventResponse{
				laterA, snapshotSourceEvent(2, 11, 2, false), a, snapshotSourceEvent(3, 100, 0, true), snapshotSourceEvent(4, 150, 9, false),
			}}
			service, model := snapshotReducerFixture(t, tc.passive, transport, func(ctx context.Context, e FoldChanged, state *FoldTotal, ec events.Context) (*FoldTotal, error) {
				batch, ok := reducers.BatchFromContext(ctx)
				if !ok || batch.Reducer != "fold" || batch.Store != "store" || batch.Namespace != "tenant" || batch.Sequence != events.EventLog || metadata.Identity(ctx).Subject != "reader" || ec.EventType.Generation != 1 {
					return nil, errors.New("lost caller identity, historical generation or batch coordinates")
				}
				if state == nil {
					state = &FoldTotal{ID: string(ec.SourceID)}
				}
				ec.Tags[0] = "callback tag" // The contribution still reports the persisted tag.
				state.Amount += e.Amount    // In-place mutation must not change earlier snapshots.
				return state, nil
			})
			ctx := metadata.WithIdentity(t.Context(), identities.Identity{Subject: "reader"})
			reader := readmodels.For(service, model)
			result, err := reader.GetSnapshots(ctx, snapshotSource)
			if err != nil || len(result) != 4 {
				t.Fatalf("got %d snapshots, want 4: %v", len(result), err)
			}
			assertSnapshotStates(t, result)
			assertFirstSnapshotContributions(t, result[0])
			raw, err := service.GetSnapshots(ctx, model.Identifier(), snapshotSource)
			if err != nil || len(raw) != 4 || !raw[2].Removed || string(raw[2].Instance) != `{}` {
				t.Fatalf("raw deletion not represented as an empty object: %v, %v", raw, err)
			}
			transport.history = nil
			if result, err := reader.GetSnapshots(ctx, snapshotSource); err != nil || result == nil || len(result) != 0 {
				t.Fatalf("missing source = %v, %v; want non-nil empty result", result, err)
			}
		})
	}
}

func assertSnapshotStates(t *testing.T, snapshots []readmodels.Snapshot[FoldTotal]) {
	t.Helper()
	for i, want := range []FoldTotal{{ID: snapshotSource, Amount: 4}, {ID: snapshotSource, Amount: 6}, {}, {ID: snapshotSource, Amount: 9}} {
		snapshot := snapshots[i]
		if snapshot.Instance != want || snapshot.CorrelationID != (metadata.CorrelationID{byte(i + 1)}) || snapshot.Removed != (i == 2) {
			t.Fatalf("snapshot %d = %+v, want state %+v and correlation %d", i, snapshot, want, i+1)
		}
	}
}

func assertFirstSnapshotContributions(t *testing.T, first readmodels.Snapshot[FoldTotal]) {
	t.Helper()
	var positions []events.SequenceNumber
	for _, event := range first.Events {
		ec := event.Context
		positions = append(positions, ec.SequenceNumber)
		if ec.SourceID != snapshotSource || ec.Subject != "other-subject" || ec.StreamID != "stream" || !slices.Equal(ec.Tags, []events.Tag{"tag"}) {
			t.Fatalf("lost source read context: %+v", ec)
		}
		if ec.EventType.Generation != 2 || len(event.GenerationalContent[1]) == 0 {
			t.Fatalf("lost source read representations: %+v", event)
		}
	}
	if !slices.Equal(positions, []events.SequenceNumber{4, 90}) || first.Occurred.Format("2006-01-02") != "2026-01-01" {
		t.Fatalf("first group positions = %v, occurred = %s", positions, first.Occurred)
	}
}

func TestReducerSnapshotsDiscardCompletedGroupsOnFailure(t *testing.T) {
	foldFailure := errors.New("fold failed")
	for _, tc := range []struct {
		name string
		want error
	}{
		{"reducer", foldFailure},
		{"decode", ErrProtocol},
		{"cancel", context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			second := snapshotSourceEvent(2, 20, 2, false)
			if tc.name == "decode" {
				second.GenerationalContent[0].Value = `{"amount":[]}`
			}
			transport := &snapshotSourceTransport{history: []*sequences.AppendedEventResponse{snapshotSourceEvent(1, 10, 1, false), second}}
			firstFolded := false
			service, model := snapshotReducerFixture(t, true, transport, func(_ context.Context, e FoldChanged, _ *FoldTotal, _ events.Context) (*FoldTotal, error) {
				if e.Amount == 1 {
					firstFolded = true
				} else if tc.name == "cancel" {
					cancel()
				} else {
					return nil, foldFailure
				}
				return &FoldTotal{Amount: e.Amount}, nil
			})
			result, err := service.GetSnapshots(ctx, model.Identifier(), snapshotSource)
			if !firstFolded || result != nil || !errors.Is(err, tc.want) {
				t.Fatalf("first group folded: %t; got %v, %v; want nil, %v", firstFolded, result, err, tc.want)
			}
		})
	}
}

func TestReducerSnapshotsRefuseUnknownRepresentations(t *testing.T) {
	event := snapshotSourceEvent(1, 10, 1, false)
	event.GenerationalContent = append(event.GenerationalContent, &sequences.KeyValuePair_Int32_String{Key: 3, Value: `{}`})
	transport := &snapshotSourceTransport{history: []*sequences.AppendedEventResponse{event}}
	service, model := snapshotReducerFixture(t, true, transport, func(_ context.Context, e FoldChanged, _ *FoldTotal, _ events.Context) (*FoldTotal, error) {
		return &FoldTotal{Amount: e.Amount}, nil
	})
	if result, err := service.GetSnapshots(t.Context(), model.Identifier(), snapshotSource); result != nil || !errors.Is(err, ErrUnsupported) {
		t.Fatalf("expected no contributions and ErrUnsupported, got %d snapshots, %v", len(result), err)
	}
}

func TestReducerSnapshotsRefuseProtectedContributions(t *testing.T) {
	current := snapshotSourceEvent(1, 10, 1, false)
	current.Context.EventType.Generation = 1 // Passive Get can decode released current content.
	current.Content = `{"amount":1}`
	current.GenerationalContent = nil
	current.OriginalContent = `{"amount":"unreleased"}`
	transport := &snapshotSourceTransport{history: []*sequences.AppendedEventResponse{current}}
	service, model := snapshotReducerFixture(t, true, transport, func(_ context.Context, e FoldChanged, _ *FoldTotal, _ events.Context) (*FoldTotal, error) {
		return &FoldTotal{Amount: e.Amount}, nil
	}, events.WithProtection(compliance.Property("amount", compliance.Classification{PII: true})))
	if result, err := readmodels.For(service, model).Get(t.Context(), snapshotSource); err != nil || !result.Exists || result.Value.Amount != 1 {
		t.Fatalf("passive read of released state failed: %v", err)
	}
	if result, err := service.GetSnapshots(t.Context(), model.Identifier(), snapshotSource); result != nil || !errors.Is(err, ErrUnsupported) {
		t.Fatalf("expected no contributions and ErrUnsupported, got %d snapshots, %v", len(result), err)
	}
}

func TestFixedKernelReleasesPassiveFoldButNotProtectedSnapshots(t *testing.T) {
	r := generationReleaseRegistry(t)
	model, err := RegisterReadModel[FoldTotal](r)
	if err != nil {
		t.Fatal("could not declare model")
	}
	var calls int
	if err := RegisterReducerHandlers(r, model, "protected-fold", []reducers.Handler{
		reducers.On(func(_ context.Context, e generationReleasePrevious, _ *FoldTotal, _ events.Context) (*FoldTotal, error) {
			calls++
			if e.Value != "alternate" {
				return nil, errors.New("unexpected historical representation")
			}
			return &FoldTotal{Amount: 1}, nil
		}),
	}, reducers.Passive()); err != nil {
		t.Fatal("could not declare passive fold")
	}
	f := newReconnectFixture(t, &supervisedKernel{readModels: countingReadModels{registrations: new(atomic.Int32)}, readFrom: func() *sequences.QueryResult_IEnumerable_AppendedEventResponse {
		response := generationReleaseRead()
		response.Data[0].Context.EventSourceId = string(snapshotSource)
		return response
	}}, "19.181.3", WithRegistry(r))
	store, err := f.client.EventStore(f.ctx, "store")
	if err != nil {
		t.Fatal("could not register store")
	}
	reader := readmodels.For(store.ReadModels(), model)
	result, err := reader.Get(f.ctx, snapshotSource)
	if err != nil || !result.Exists || calls != 1 {
		t.Fatal("passive fold did not receive the released alternate")
	}
	if snapshots, err := reader.GetSnapshots(f.ctx, snapshotSource); !errors.Is(err, ErrUnsupported) || len(snapshots) != 0 || calls != 1 {
		t.Fatal("protected contributions must still be refused before folding")
	}
}
