// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package readmodels

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"time"

	contracts "github.com/cratis/chronicle.go/contracts/readmodelexplorer"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/internal/kernelcapability"
	"github.com/cratis/chronicle.go/internal/wire"
	"github.com/cratis/chronicle.go/metadata"
)

// Snapshot owns a correlation-grouped model state and its contributions.
// Correlations are grouped globally: A/B/A produces groups A then B, not three
// contiguous groups. Snapshots are not optimistic-concurrency or decision-read evidence.
type Snapshot[T any] struct {
	// Instance is the state after the group. When Removed is true it is the zero
	// value for a typed reader or {} for a raw service read.
	Instance T
	// Events contains raw, server-released contributions with their context.
	// Reducers use source history. Projection snapshots do not carry event IDs,
	// original content, revisions or alternate generations. Unknown projection
	// event types remain raw.
	Events []events.Appended
	// Occurred is the first contributing event's timestamp, not commit time.
	Occurred time.Time
	// CorrelationID belongs to this group, not the response envelope.
	CorrelationID metadata.CorrelationID
	// Removed reports that a local reducer left no model after the group.
	// It is always false for projections because the kernel does not report removal.
	Removed bool
}

// GetSnapshots reads correlation-grouped model history for a nonblank, specific
// key. Correlations are grouped globally, so the last snapshot can differ from
// Get for the same key. Use Get for the current state.
// Reducers fold source history locally and require a local reducer plan.
// Reducer contributions with protection or unknown generations are refused
// with ErrUnsupported because not every representation is guaranteed released.
// Projection replay refuses unknown/defaulted/relationship producers. Classified
// projection states are released by the kernel with their original subjects from
// 19.32.2; older or unverified kernels are refused with ErrUnsupported.
// Success returns a non-nil slice. Any error or cancellation discards all
// results. No sessions are created.
func (s *Service) GetSnapshots(ctx context.Context, model Identifier, key Key) ([]Snapshot[json.RawMessage], error) {
	d, ok := s.catalog.LookupIdentifier(model)
	if !ok {
		return nil, notRegistered()
	}
	return s.getSnapshots(ctx, d, key)
}

func (s *Service) getSnapshots(ctx context.Context, d Descriptor, key Key) (result []Snapshot[json.RawMessage], err error) {
	// Needs added by admission travel with every RPC of this read and are
	// re-checked against the generation that dispatches it.
	ctx = kernelcapability.Track(ctx)
	defer func() {
		if err == nil {
			err = ctx.Err()
		}
		if err != nil {
			result, err = nil, readFailure(err)
		}
	}()
	if err = s.validateSnapshotRead(ctx, d, key); err != nil {
		return nil, err
	}
	if kind, _ := d.Observer(); kind == Reducer {
		return s.reducerSnapshots(ctx, d, key)
	}
	response, err := s.explorer.AllSnapshotsForReadModel(ctx, &contracts.AllSnapshotsForReadModelRequest{
		EventStore: string(s.store), Namespace: string(s.namespace), ReadModel: string(d.Identifier()),
		ReadModelKey: string(key), EventSequenceId: string(d.EventSequence()), Grouping: "Correlation",
	})
	if err != nil {
		return nil, wire.RPCError(err)
	}
	if err = wire.CheckEnvelope(response); err != nil {
		return nil, err
	}
	return s.decodeSnapshots(ctx, d, response.Data)
}

func (s *Service) validateSnapshotRead(ctx context.Context, d Descriptor, key Key) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(string(key)) == "" {
		return invalid("nonblank read-model key required")
	}
	kind, _ := d.Observer()
	if key != "*" {
		switch kind {
		case Reducer:
			return nil
		case Projection:
			return s.validateProjectionReplay(ctx, d)
		}
	}
	return fmt.Errorf("%w: snapshots require a projection or reducer and a specific key", faults.ErrUnsupported)
}

func (s *Service) reducerSnapshots(ctx context.Context, d Descriptor, key Key) ([]Snapshot[json.RawMessage], error) {
	if s.snapshotReader == nil {
		return nil, fmt.Errorf("%w: local reducer snapshot reader required", faults.ErrUnsupported)
	}
	result, err := s.snapshotReader(ctx, d, key)
	if err != nil {
		return nil, err
	}
	for i := range result {
		if result[i].Removed {
			continue
		}
		result[i].Instance, err = releasedDocument(ctx, d, result[i].Instance)
		if err != nil {
			return nil, err
		}
	}
	if result == nil {
		result = []Snapshot[json.RawMessage]{}
	}
	return result, nil
}

func (s *Service) decodeSnapshots(ctx context.Context, d Descriptor, snapshots []*contracts.ReadModelSnapshotResponse) ([]Snapshot[json.RawMessage], error) {
	result := make([]Snapshot[json.RawMessage], 0, len(snapshots))
	for _, snapshot := range snapshots {
		decoded, err := s.decodeSnapshot(ctx, d, snapshot)
		if err != nil {
			return nil, err
		}
		result = append(result, decoded)
	}
	return result, nil
}

func (s *Service) decodeSnapshot(ctx context.Context, d Descriptor, snapshot *contracts.ReadModelSnapshotResponse) (Snapshot[json.RawMessage], error) {
	if snapshot == nil {
		return Snapshot[json.RawMessage]{}, faults.ErrProtocol
	}
	occurred, err := snapshotTime(snapshot.Occurred)
	if err != nil {
		return Snapshot[json.RawMessage]{}, err
	}
	instance, err := releasedDocument(ctx, d, json.RawMessage(snapshot.Instance))
	if err != nil {
		return Snapshot[json.RawMessage]{}, err
	}
	contributions, err := s.decodeSnapshotContributions(ctx, d, snapshot.Events)
	if err != nil {
		return Snapshot[json.RawMessage]{}, err
	}
	return Snapshot[json.RawMessage]{Instance: instance, Events: contributions, Occurred: occurred, CorrelationID: wire.Correlation(snapshot.CorrelationId)}, nil
}

func (s *Service) decodeSnapshotContributions(ctx context.Context, d Descriptor, contributions []*contracts.Event) ([]events.Appended, error) {
	result := make([]events.Appended, len(contributions))
	for i, contribution := range contributions {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var err error
		result[i], err = s.snapshotEvent(d, contribution)
		if err != nil {
			return nil, err
		}
		if err := s.validateSnapshotContribution(result[i]); err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (s *Service) validateSnapshotContribution(contribution events.Appended) error {
	descriptor, known := s.snapshotEvents[contribution.Context.EventType]
	if !known {
		return nil
	}
	// The kernel released with this event generation's schema before
	// projecting. Validate its plaintext shape, never decrypt it again
	// with either the event schema or the read-model schema.
	if err := readCodec(func() error {
		return descriptor.Unmarshal(contribution.Content, reflect.New(descriptor.GoType()).Interface())
	}); err != nil {
		return &ReleaseError{Cause: err}
	}
	return nil
}

// GetSnapshots decodes each state through the frozen model plan; contributions
// remain raw and can be decoded using events.Decode and the event catalog.
// No partial snapshot or metadata is returned on late codec failure/cancellation.
func (r *Reader[T]) GetSnapshots(ctx context.Context, key Key) ([]Snapshot[T], error) {
	d, err := r.descriptor()
	if err != nil {
		return nil, err
	}
	raw, err := r.service.getSnapshots(ctx, d, key)
	if err != nil {
		return nil, err
	}
	return decodeSnapshotStates[T](ctx, d, raw)
}

func decodeSnapshotStates[T any](ctx context.Context, d Descriptor, raw []Snapshot[json.RawMessage]) ([]Snapshot[T], error) {
	result := make([]Snapshot[T], len(raw))
	for i, snapshot := range raw {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		result[i] = Snapshot[T]{Events: snapshot.Events, Occurred: snapshot.Occurred, CorrelationID: snapshot.CorrelationID, Removed: snapshot.Removed}
		if snapshot.Removed {
			continue
		}
		value, err := d.Unmarshal(snapshot.Instance)
		if err != nil {
			return nil, readFailure(err)
		}
		result[i].Instance = *value.(*T)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}
