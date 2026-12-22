// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicletest

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cratis/chronicle.go/contracts/clients"
	constraintcontracts "github.com/cratis/chronicle.go/contracts/events/constraints"
	"github.com/cratis/chronicle.go/contracts/eventstores"
	"github.com/cratis/chronicle.go/contracts/eventtypes"
	"github.com/cratis/chronicle.go/contracts/namespaces"
	projectioncontracts "github.com/cratis/chronicle.go/contracts/projections"
	modelcontracts "github.com/cratis/chronicle.go/contracts/readmodels"
	"github.com/cratis/chronicle.go/contracts/sequences"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

type sequenceKey struct{ store, namespace, sequence string }
type substituteKernel struct {
	clients.UnimplementedConnectionServiceServer
	eventstores.UnimplementedEventStoresServer
	eventtypes.UnimplementedEventTypesServer
	namespaces.UnimplementedNamespacesServer
	sequences.UnimplementedEventSequencesServer
	constraintcontracts.UnimplementedConstraintsServer
	mu         sync.Mutex
	events     map[sequenceKey][]*sequences.AppendedEventResponse
	visibility map[[2]string]eventtypes.EventTypeVisibility // store and type ID
	refused    map[events.TypeID]string                     // missing behavior by type ID; frozen before opening the first store
	now        func() time.Time                             // nil stamps appends deterministically by position
}

func substituteConnection() *substituteTransport { return newSubstituteKernel().connect() }

func newSubstituteKernel() *substituteKernel {
	return &substituteKernel{
		events:     make(map[sequenceKey][]*sequences.AppendedEventResponse),
		visibility: make(map[[2]string]eventtypes.EventTypeVisibility),
	}
}

func (kernel *substituteKernel) connect() *substituteTransport {
	transport := newSubstituteTransport()
	clients.RegisterConnectionServiceServer(transport, kernel)
	eventstores.RegisterEventStoresServer(transport, kernel)
	eventtypes.RegisterEventTypesServer(transport, kernel)
	namespaces.RegisterNamespacesServer(transport, kernel)
	sequences.RegisterEventSequencesServer(transport, kernel)
	constraintcontracts.RegisterConstraintsServer(transport, kernel)
	modelcontracts.RegisterReadModelsServer(transport, &substituteModels{})
	projectioncontracts.RegisterProjectionsServer(transport, &substituteProjections{})
	return transport
}
func unsupported(layer string) error {
	return status.Error(codes.Unimplemented, "substituted scenario does not implement "+layer+"; use a real kernel")
}
func (*substituteKernel) CheckCompatibility(context.Context, *clients.CompatibilityRequest) (*clients.CompatibilityResponse, error) {
	return &clients.CompatibilityResponse{IsCompatible: true, ServerVersion: "substituted-scenario-not-a-kernel"}, nil
}
func (*substituteKernel) Connect(request *clients.ConnectRequest, stream grpc.ServerStreamingServer[clients.ConnectionKeepAlive]) error {
	if err := stream.Send(&clients.ConnectionKeepAlive{ConnectionId: request.ConnectionId}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}
func (*substituteKernel) ConnectionKeepAlive(context.Context, *clients.ConnectionKeepAlive) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}
func (*substituteKernel) EnsureEventStore(context.Context, *eventstores.EnsureEventStoreRequest) (*eventstores.CommandResult, error) {
	return &eventstores.CommandResult{IsAuthorized: true}, nil
}
func (*substituteKernel) EnsureNamespace(context.Context, *namespaces.EnsureNamespaceRequest) (*namespaces.CommandResult, error) {
	return &namespaces.CommandResult{IsAuthorized: true}, nil
}
func (k *substituteKernel) RegisterEventTypes(_ context.Context, r *eventtypes.RegisterEventTypesRequest) (*eventtypes.CommandResult, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	for _, registration := range r.GetTypes() {
		if visibility := registration.GetVisibility(); visibility != eventtypes.EventTypeVisibility_Unspecified {
			k.visibility[[2]string{r.GetEventStore(), registration.GetType().GetId()}] = visibility
		}
	}
	return &eventtypes.CommandResult{IsAuthorized: true}, nil
}

// refusal checks visibility with k.mu held.
func (k *substituteKernel) refusal(store, sequence, typeID string) string {
	visibility := k.visibility[[2]string{store, typeID}]
	switch {
	case sequence == string(events.EventLog) && visibility == eventtypes.EventTypeVisibility_Public:
		return string(eventsequences.PublicEventTypeCannotBeAppendedToEventLog)
	case sequence == string(events.Outbox) && visibility == eventtypes.EventTypeVisibility_Private:
		return string(eventsequences.PrivateEventTypeCannotBeAppendedToOutbox)
	default:
		return ""
	}
}
func (*substituteKernel) Register(_ context.Context, r *constraintcontracts.RegisterConstraintsRequest) (*emptypb.Empty, error) {
	if len(r.Constraints) != 0 {
		return nil, unsupported("constraint enforcement")
	}
	return &emptypb.Empty{}, nil
}

type substituteModels struct {
	modelcontracts.UnimplementedReadModelsServer
}

func (*substituteModels) RegisterMany(_ context.Context, r *modelcontracts.RegisterManyRequest) (*emptypb.Empty, error) {
	if len(r.ReadModels) != 0 {
		return nil, unsupported("read-model registration")
	}
	return &emptypb.Empty{}, nil
}

type substituteProjections struct {
	projectioncontracts.UnimplementedProjectionsServer
}

func (*substituteProjections) Register(_ context.Context, r *projectioncontracts.RegisterRequest) (*emptypb.Empty, error) {
	if len(r.Projections) != 0 {
		return nil, unsupported("projection execution")
	}
	return &emptypb.Empty{}, nil
}
func checkScope(scope *sequences.ConcurrencyScope) error {
	if scope != nil && (scope.ExpectsNoMatchingEvent || scope.SequenceNumber != ^uint64(0)) {
		return unsupported("concurrency enforcement")
	}
	return nil
}

// namedSourceNeedsType reports whether a named source has no explicit source type.
func namedSourceNeedsType(name, sourceType string) bool {
	return name != "" && (sourceType == "" || sourceType == "Default")
}
func (k *substituteKernel) append(r *sequences.AppendRequest) uint64 {
	key := sequenceKey{r.EventStore, r.Namespace, r.EventSequenceId}
	position := uint64(len(k.events[key]))
	occurred := r.Occurred
	if occurred == nil || occurred.Value == "" {
		stamp := time.Unix(0, int64(position))
		if k.now != nil {
			stamp = k.now()
		}
		occurred = &sequences.SerializableDateTimeOffset{Value: stamp.UTC().Format(time.RFC3339Nano)}
	}
	// Substituted scenarios keep EventSource metadata only: there is no source
	// registry or validation. A named source with an empty or Default type is
	// stored with the name as its type, mirroring the kernel's success rewrite.
	sourceType := r.EventSourceType
	if namedSourceNeedsType(r.EventSource, sourceType) {
		sourceType = r.EventSource
	}
	event := &sequences.AppendedEventResponse{Id: strconv.FormatUint(position, 10), Content: r.Content, OriginalContent: r.Content,
		Context: &sequences.EventContext{EventType: r.EventType, EventSourceId: r.EventSourceId, EventSourceType: sourceType, EventSource: r.EventSource, EventStreamType: r.EventStreamType, EventStreamId: r.EventStreamId,
			SequenceNumber: position, Occurred: occurred, CorrelationId: r.CorrelationId, Causation: r.Causation, CausedBy: r.CausedBy, Tags: r.Tags, Subject: r.Subject}}
	k.events[key] = append(k.events[key], proto.Clone(event).(*sequences.AppendedEventResponse))
	return position
}
func (k *substituteKernel) checkRefused(event *sequences.EventType) error {
	if behavior, refused := k.refused[events.TypeID(event.GetId())]; refused {
		return unsupported(behavior)
	}
	return nil
}

func (k *substituteKernel) Append(_ context.Context, r *sequences.AppendRequest) (*sequences.CommandResult_AppendResponse, error) {
	if err := checkScope(r.ConcurrencyScope); err != nil {
		return nil, err
	}
	if err := k.checkRefused(r.EventType); err != nil {
		return nil, err
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if code := k.refusal(r.EventStore, r.EventSequenceId, r.GetEventType().GetId()); code != "" {
		return &sequences.CommandResult_AppendResponse{IsAuthorized: true, Response: &sequences.AppendResponse{CorrelationId: r.CorrelationId, HasErrors: true, Errors: []string{code}}}, nil
	}
	position := k.append(r)
	return &sequences.CommandResult_AppendResponse{IsAuthorized: true, Response: &sequences.AppendResponse{IsSuccess: true, CorrelationId: r.CorrelationId, SequenceNumber: position}}, nil
}
func (k *substituteKernel) AppendMany(_ context.Context, r *sequences.AppendManyRequest) (*sequences.CommandResult_AppendManyResponse, error) {
	if err := checkScope(r.ConcurrencyScope); err != nil {
		return nil, err
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	for _, event := range r.Events {
		if err := k.checkRefused(event.GetEventType()); err != nil {
			return nil, err
		}
		if code := k.refusal(r.EventStore, r.EventSequenceId, event.GetEventType().GetId()); code != "" {
			return &sequences.CommandResult_AppendManyResponse{IsAuthorized: true, Response: &sequences.AppendManyResponse{CorrelationId: r.CorrelationId, HasErrors: true, Errors: []string{code}}}, nil
		}
	}
	positions := make([]uint64, 0, len(r.Events))
	for _, event := range r.Events {
		positions = append(positions, k.append(&sequences.AppendRequest{EventStore: r.EventStore, Namespace: r.Namespace, EventSequenceId: r.EventSequenceId, EventSourceId: r.EventSourceId,
			EventType: event.EventType, Content: event.Content, Subject: event.Subject, Occurred: r.Occurred, CorrelationId: r.CorrelationId, Tags: r.Tags, Causation: r.Causation, CausedBy: r.CausedBy, EventSourceType: "Default", EventStreamType: "All", EventStreamId: "Default"}))
	}
	return &sequences.CommandResult_AppendManyResponse{IsAuthorized: true, Response: &sequences.AppendManyResponse{IsSuccess: true, CorrelationId: r.CorrelationId, SequenceNumbers: positions}}, nil
}
func (k *substituteKernel) selectEvents(key sequenceKey, source, sourceType, streamType, streamID string, types string, from uint64) []*sequences.AppendedEventResponse {
	k.mu.Lock()
	defer k.mu.Unlock()
	var result []*sequences.AppendedEventResponse
	for _, event := range k.events[key] {
		c := event.Context
		if c.SequenceNumber < from || source != "" && source != c.EventSourceId || sourceType != "" && sourceType != c.EventSourceType || streamType != "" && streamType != "All" && streamType != c.EventStreamType || streamID != "" && streamID != c.EventStreamId || len(types) > 0 && !slices.Contains(strings.Split(types, ","), c.EventType.Id) {
			continue
		}
		result = append(result, proto.Clone(event).(*sequences.AppendedEventResponse))
	}
	return result
}
func (k *substituteKernel) ForEventSourceIdAndEventTypes(_ context.Context, r *sequences.ForEventSourceIdAndEventTypesRequest) (*sequences.QueryResult_IEnumerable_AppendedEventResponse, error) {
	return &sequences.QueryResult_IEnumerable_AppendedEventResponse{IsAuthorized: true, Data: k.selectEvents(sequenceKey{r.EventStore, r.Namespace, r.EventSequenceId}, r.EventSourceId, r.EventSourceType, r.EventStreamType, r.EventStreamId, r.EventTypeIds, 0)}, nil
}
func (k *substituteKernel) FromSequenceNumber(_ context.Context, r *sequences.FromSequenceNumberRequest) (*sequences.QueryResult_IEnumerable_AppendedEventResponse, error) {
	return &sequences.QueryResult_IEnumerable_AppendedEventResponse{IsAuthorized: true, Data: k.selectEvents(sequenceKey{r.EventStore, r.Namespace, r.EventSequenceId}, r.EventSourceId, "", "", "", r.EventTypeIds, r.FromEventSequenceNumber)}, nil
}
func (k *substituteKernel) TailSequenceNumber(_ context.Context, r *sequences.TailSequenceNumberRequest) (*sequences.QueryResult_EventSequenceTailResponse, error) {
	loaded := k.selectEvents(sequenceKey{r.EventStore, r.Namespace, r.EventSequenceId}, r.EventSourceId, r.EventSourceType, r.EventStreamType, r.EventStreamId, r.EventTypeIds, 0)
	position := ^uint64(0)
	if len(loaded) > 0 {
		position = loaded[len(loaded)-1].Context.SequenceNumber
	}
	return &sequences.QueryResult_EventSequenceTailResponse{IsAuthorized: true, Data: &sequences.EventSequenceTailResponse{SequenceNumber: position}}, nil
}
func (k *substituteKernel) HasEventsForEventSourceId(_ context.Context, r *sequences.HasEventsForEventSourceIdRequest) (*sequences.QueryResult_EventSourceEventsResponse, error) {
	loaded := k.selectEvents(sequenceKey{r.EventStore, r.Namespace, r.EventSequenceId}, r.EventSourceId, "", "", "", "", 0)
	return &sequences.QueryResult_EventSourceEventsResponse{IsAuthorized: true, Data: &sequences.EventSourceEventsResponse{HasEvents: len(loaded) > 0}}, nil
}
