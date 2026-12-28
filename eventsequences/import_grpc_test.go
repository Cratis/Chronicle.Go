// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package eventsequences

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/cratis/chronicle.go/contracts/imports"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/internal/wire"
	"github.com/cratis/chronicle.go/metadata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

type importsServer struct {
	imports.UnimplementedImportsServer
	mu              sync.Mutex
	id              ImportID
	begun           *imports.BeginImportRequest
	chunks          []*imports.AddImportChunkRequest
	complete        *imports.CompleteImportRequest
	rejectionReason string
	denyRead        bool
	missing         *imports.QueryResult_ImportProgressResponse
	// reads and updates replace the default answers of GetImport, one per call, and the frames of ObserveImport.
	reads, updates []*imports.QueryResult_ImportProgressResponse
}

func (s *importsServer) BeginImport(_ context.Context, request *imports.BeginImportRequest) (*imports.CommandResult_BeginImportResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.begun = request
	return &imports.CommandResult_BeginImportResponse{IsAuthorized: true, Response: &imports.BeginImportResponse{ImportId: request.ImportId, MaxChunkEvents: 2}}, nil
}

func (s *importsServer) AddImportChunk(_ context.Context, request *imports.AddImportChunkRequest) (*imports.CommandResult_AddImportChunkResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.chunks = append(s.chunks, request)
	return &imports.CommandResult_AddImportChunkResponse{IsAuthorized: true, Response: &imports.AddImportChunkResponse{ChunkIndex: request.ChunkIndex}}, nil
}

func (s *importsServer) CompleteImport(_ context.Context, request *imports.CompleteImportRequest) (*imports.CommandResult_AbandonImportResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.complete = request
	return &imports.CommandResult_AbandonImportResponse{IsAuthorized: true, Response: &imports.AbandonImportResponse{State: imports.ImportState_Validating}}, nil
}

func (s *importsServer) progress() *imports.ImportProgressResponse {
	if s.rejectionReason != "" {
		return &imports.ImportProgressResponse{ImportId: wire.Guid(metadata.CorrelationID(s.id)), EventSequenceId: "event-log", State: imports.ImportState_Failed,
			EventsStaged: 1, RejectedCount: 1, FailureReason: "invalid source", Rejections: []*imports.ImportEventRejection{{Index: 0, EventType: "imported+2", Reasons: []string{s.rejectionReason}}}}
	}
	return &imports.ImportProgressResponse{ImportId: wire.Guid(metadata.CorrelationID(s.id)), EventSequenceId: "event-log", State: imports.ImportState_Completed,
		EventsStaged: 3, EventsCommitted: 3, FirstSequenceNumber: 0, LastSequenceNumber: 2,
		Rejections: []*imports.ImportEventRejection{{Index: 1, EventType: "imported+1", Reasons: []string{"late"}}}}
}

func (s *importsServer) GetImport(context.Context, *imports.GetImportRequest) (*imports.QueryResult_ImportProgressResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.reads) > 0 {
		read := s.reads[0]
		s.reads = s.reads[1:]
		return read, nil
	}
	if s.denyRead {
		return &imports.QueryResult_ImportProgressResponse{IsAuthorized: false}, nil
	}
	if s.missing != nil {
		return s.missing, nil
	}
	return &imports.QueryResult_ImportProgressResponse{IsAuthorized: true, Data: s.progress()}, nil
}

func (s *importsServer) ObserveImport(_ *imports.ObserveImportRequest, stream grpc.ServerStreamingServer[imports.QueryResult_ImportProgressResponse]) error {
	staging := s.progress()
	staging.State, staging.EventsCommitted = imports.ImportState_Staging, 0
	updates := s.updates
	if updates == nil {
		updates = []*imports.QueryResult_ImportProgressResponse{{IsAuthorized: true, Data: staging}, {IsAuthorized: true, Data: s.progress()}}
	}
	for _, update := range updates {
		if err := stream.Send(update); err != nil {
			return err
		}
	}
	return nil
}

func grpcImportFixture(t *testing.T, register bool) (*Sequence, *importsServer) {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	fake := &importsServer{}
	fake.id, _ = NewImportID()
	if register {
		imports.RegisterImportsServer(server, fake)
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	definition, err := events.Define[imported](events.WithID("imported"))
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := events.NewCatalog(definition.Descriptor())
	if err != nil {
		t.Fatal(err)
	}
	sequence, err := New("store", "Default", "event-log", catalog, conn)
	if err != nil {
		t.Fatal(err)
	}
	return sequence, fake
}

func TestImportOverTheImportsService(t *testing.T) {
	sequence, server := grpcImportFixture(t, true)
	correlation, _ := metadata.NewCorrelationID()
	zero := events.SequenceNumber(0)
	values := []Entry{
		{Source: "a", EventSource: "Billing", Route: Route{SourceType: "Explicit", StreamType: "changes", StreamID: "west"}, Event: imported{Name: "1"}, CorrelationID: correlation, SourceSequenceNumber: &zero, IdempotencyKey: "k1", Generation: 2},
		{Source: "a", Event: imported{Name: "2"}},
		{Source: "b", Event: imported{Name: "3"}},
	}
	result, err := sequence.Import(t.Context(), ImportEntries(values), WithImportID(server.id), WithOnInvalid(SkipInvalidEvents))
	if err != nil {
		t.Fatal(err)
	}
	assertSuccessfulImport(t, result, server.id)
	session, err := sequence.ReattachImport(t.Context(), server.id)
	if err != nil {
		t.Fatal(err)
	}
	var states []ImportState
	if err := session.ObserveProgress(t.Context(), func(progress ImportProgress) { states = append(states, progress.State) }); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(states, []ImportState{ImportStaging, ImportCompleted}) {
		t.Fatalf("progress states = %v", states)
	}
	assertImportChunkRequests(t, server)
	assertImportedSourceEvent(t, server.chunks[0].Events[0], correlation)
}

func TestImportKeepsTheCompletionReplyWhenGRPCReadIsDenied(t *testing.T) {
	sequence, server := grpcImportFixture(t, true)
	server.mu.Lock()
	server.denyRead = true
	server.mu.Unlock()
	session, err := sequence.BeginImport(t.Context(), WithImportID(server.id), WithoutWaitingForCommit())
	if err != nil {
		t.Fatal(err)
	}
	result, err := session.Complete(t.Context())
	if err != nil {
		t.Fatalf("Complete error = %v, want the completion reply as a result", err)
	}
	assertImportResultWithoutCounts(t, result, server.id, ImportValidating, "")
}

func TestCompleteReportsAMissingImportAsFailedOverGRPC(t *testing.T) {
	for _, tc := range []struct {
		name string
		data *imports.ImportProgressResponse
	}{
		{name: "absent data"},
		{name: "absent import id", data: &imports.ImportProgressResponse{}},
		{name: "empty import id", data: &imports.ImportProgressResponse{ImportId: wire.Guid(metadata.CorrelationID{})}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sequence, server := grpcImportFixture(t, true)
			server.mu.Lock()
			server.missing = &imports.QueryResult_ImportProgressResponse{IsAuthorized: true, Data: tc.data}
			server.mu.Unlock()
			session, err := sequence.BeginImport(t.Context(), WithImportID(server.id), fastImports)
			if err != nil {
				t.Fatal(err)
			}
			// The deadline bounds the test if Complete keeps polling a missing import.
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			result, err := session.Complete(ctx)
			if err != nil {
				t.Fatalf("Complete error = %v, want a failed import result", err)
			}
			assertImportResultWithoutCounts(t, result, server.id, ImportFailed, fmt.Sprintf("Import '%s' does not exist.", server.id))
		})
	}
}

// withWarning is an authorized answer the kernel qualified. .NET counts any validation entry on a query as a refusal.
func withWarning(data *imports.ImportProgressResponse) *imports.QueryResult_ImportProgressResponse {
	return &imports.QueryResult_ImportProgressResponse{IsAuthorized: true, Data: data,
		ValidationResults: []*imports.ValidationResult{{Severity: imports.ValidationResultSeverity_Warning, Message: "storage is catching up"}}}
}

func TestCompleteReadsAgainAfterAWarningOverGRPC(t *testing.T) {
	sequence, server := grpcImportFixture(t, true)
	server.reads = []*imports.QueryResult_ImportProgressResponse{withWarning(nil)}
	session, err := sequence.BeginImport(t.Context(), WithImportID(server.id), fastImports)
	if err != nil {
		t.Fatal(err)
	}
	result, err := session.Complete(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	assertSuccessfulImport(t, result, server.id)
}

func TestImportKeepsTheCompletionReplyWhenTheReadHasAWarningOverGRPC(t *testing.T) {
	sequence, server := grpcImportFixture(t, true)
	server.reads = []*imports.QueryResult_ImportProgressResponse{withWarning(server.progress())}
	session, err := sequence.BeginImport(t.Context(), WithImportID(server.id), WithoutWaitingForCommit())
	if err != nil {
		t.Fatal(err)
	}
	result, err := session.Complete(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	assertImportResultWithoutCounts(t, result, server.id, ImportValidating, "")
}

func TestObserveProgressStopsOnAWarningOverGRPC(t *testing.T) {
	sequence, server := grpcImportFixture(t, true)
	server.updates = []*imports.QueryResult_ImportProgressResponse{withWarning(server.progress())}
	session, err := sequence.BeginImport(t.Context(), WithImportID(server.id))
	if err != nil {
		t.Fatal(err)
	}
	var refusal *wire.EnvelopeError
	err = session.ObserveProgress(t.Context(), func(progress ImportProgress) { t.Errorf("unexpected progress %+v", progress) })
	if !errors.As(err, &refusal) || len(refusal.ValidationResults) != 1 {
		t.Fatalf("ObserveProgress error = %v, want the refusal with its validation result", err)
	}
}

func TestObserveProgressSkipsAnUpdateWithoutAnImportOverGRPC(t *testing.T) {
	sequence, server := grpcImportFixture(t, true)
	empty := &imports.ImportProgressResponse{ImportId: wire.Guid(metadata.CorrelationID{})}
	server.updates = []*imports.QueryResult_ImportProgressResponse{{IsAuthorized: true, Data: empty}, {IsAuthorized: true, Data: server.progress()}}
	session, err := sequence.BeginImport(t.Context(), WithImportID(server.id))
	if err != nil {
		t.Fatal(err)
	}
	var ids []ImportID
	if err := session.ObserveProgress(t.Context(), func(progress ImportProgress) { ids = append(ids, progress.ImportID) }); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(ids, []ImportID{server.id}) {
		t.Fatalf("progress for imports %v, want only %v", ids, server.id)
	}
}

func TestReadsReportAnEmptyImportIDAsNotFoundOverGRPC(t *testing.T) {
	sequence, server := grpcImportFixture(t, true)
	server.missing = &imports.QueryResult_ImportProgressResponse{IsAuthorized: true,
		Data: &imports.ImportProgressResponse{ImportId: wire.Guid(metadata.CorrelationID{})}}
	session, err := sequence.BeginImport(t.Context(), WithImportID(server.id))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := session.Progress(t.Context()); !errors.Is(err, ErrImportNotFound) {
		t.Errorf("Progress error = %v, want ErrImportNotFound", err)
	}
	if _, err := sequence.ReattachImport(t.Context(), server.id); !errors.Is(err, ErrImportNotFound) {
		t.Errorf("ReattachImport error = %v, want ErrImportNotFound", err)
	}
}

func TestImportMergesNamedTagsOverGRPC(t *testing.T) {
	sequence, server := grpcImportFixture(t, true)
	entry := events.NamedTag{Name: "region", Value: "entry"}
	ambient := events.NamedTag{Name: "region", Value: "ambient"}
	sequence.outgoing.TagEnrichers = []events.EventTagEnricher{
		func(_ context.Context, data events.EventTagContext) ([]events.NamedTag, error) {
			if data.EventType != (events.TypeRef{ID: "imported", Generation: 2}) || !slices.Equal(data.ExistingTags, []events.NamedTag{entry}) {
				t.Errorf("enricher input: type=%v explicit tags=%v", data.EventType, data.ExistingTags)
			}
			return []events.NamedTag{{Name: "region", Value: "enriched"}, ambient}, nil
		},
	}
	ctx := events.WithAmbientTags(t.Context(), entry, ambient, events.NamedTag{Name: "audience", Value: "billing"})
	entries := []Entry{{Source: "a", Event: imported{Name: "1"}, Generation: 2, NamedTags: []events.NamedTag{entry, entry}}}
	if _, err := sequence.Import(ctx, ImportEntries(entries), WithImportID(server.id), WithoutWaitingForCommit()); err != nil {
		t.Fatal(err)
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	if len(server.chunks) != 1 || len(server.chunks[0].Events) != 1 {
		t.Fatalf("want one event in one import chunk, got %v", server.chunks)
	}
	want := []*imports.NamedTag{{Name: "region", Value: "entry"}, {Name: "region", Value: "ambient"}, {Name: "region", Value: "enriched"}}
	got := server.chunks[0].Events[0].NamedTags
	if !slices.EqualFunc(got, want, func(a, b *imports.NamedTag) bool { return proto.Equal(a, b) }) {
		t.Fatalf("wire named tags = %v, want %v", got, want)
	}
}

func assertSuccessfulImport(t *testing.T, result ImportResult, id ImportID) {
	t.Helper()
	if !result.IsSuccess() {
		t.Fatalf("result = %+v", result)
	}
	if result.ImportID != id {
		t.Fatal(result.ImportID)
	}
	if result.FirstSequenceNumber != 0 || result.LastSequenceNumber != 2 {
		t.Fatalf("positions = %+v", result)
	}
	if len(result.Rejections) != 1 {
		t.Fatal(result.Rejections)
	}
	if !slices.Equal(result.Rejections[0].Reasons, []string{"late"}) {
		t.Fatal(result.Rejections)
	}
}

func assertImportChunkRequests(t *testing.T, server *importsServer) {
	t.Helper()
	if ImportID(wire.Correlation(server.begun.ImportId)) != server.id {
		t.Fatal(server.begun)
	}
	if server.begun.OnInvalid != imports.OnInvalidEvent_Skip || server.begun.EventSequenceId != "event-log" {
		t.Fatal(server.begun)
	}
	if len(server.chunks) != 2 {
		t.Fatal(server.chunks)
	}
	if server.chunks[1].FirstEventIndex != 2 {
		t.Fatal(server.chunks[1])
	}
	if server.complete.ExpectedChunks != 2 || server.complete.ExpectedEvents != 3 {
		t.Fatal(server.complete)
	}
}

func assertImportedSourceEvent(t *testing.T, first *imports.ImportEvent, correlation metadata.CorrelationID) {
	t.Helper()
	if wire.Correlation(first.CorrelationId) != correlation {
		t.Fatal(first.CorrelationId)
	}
	if first.EventType.Generation != 2 {
		t.Fatal(first.EventType)
	}
	for field, values := range map[string][2]string{
		"idempotency": {first.IdempotencyKey, "k1"}, "source ID": {first.EventSourceId, "a"}, "source": {first.EventSource, "Billing"},
		"type": {first.EventSourceType, "Explicit"}, "stream type": {first.EventStreamType, "changes"}, "stream ID": {first.EventStreamId, "west"},
	} {
		if values[0] != values[1] {
			t.Errorf("%s = %q, want %q", field, values[0], values[1])
		}
	}
}

func TestImportEventCarriesASourceSequenceNumberOfZero(t *testing.T) {
	zero, five := uint64(0), uint64(5)
	encoded := func(number *uint64) []byte {
		event, err := importEventContract(&importEvent{eventType: nil, sourceSequenceNumber: number})
		if err != nil {
			t.Fatal(err)
		}
		data, err := proto.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	field16 := []byte{0x80, 0x01}
	if data := encoded(&zero); !bytes.Contains(data, append(field16, 0x00)) {
		t.Fatalf("zero not present: % x", data)
	}
	if data := encoded(&five); !bytes.Contains(data, append(field16, 0x05)) || bytes.Count(data, field16) != 1 {
		t.Fatalf("five: % x", data)
	}
	if data := encoded(nil); bytes.Contains(data, field16) {
		t.Fatalf("absent number encoded: % x", data)
	}
}

func TestImportsServiceMissingIsUnsupported(t *testing.T) {
	sequence, _ := grpcImportFixture(t, false)
	if _, err := sequence.BeginImport(t.Context()); !errors.Is(err, faults.ErrUnsupported) {
		t.Fatalf("err = %v", err)
	}
}
