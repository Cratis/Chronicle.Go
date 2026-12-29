// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package captures

import (
	"context"
	"errors"
	"testing"

	contracts "github.com/cratis/chronicle.go/contracts/captures"
	"github.com/cratis/chronicle.go/internal/wire"
	"github.com/cratis/chronicle.go/metadata"
	"github.com/google/uuid"
	"google.golang.org/grpc"
)

var (
	managedID          = uuid.MustParse("3fa85f64-5717-4562-b3fc-2c963f66afa6")
	managedDeclaration = "capture Rates\n  source api\n    api Rates\n  key id\n"
)

// kernel is a Captures service that holds what it is given, so a spec reads the calls the client made.
type kernel struct {
	contracts.CapturesClient
	held    []*contracts.CaptureDetailsResponse
	calls   []string
	reject  []*contracts.CaptureValidationMessage
	events  []*contracts.CapturedEventResponse
	request *contracts.CapturedEventsRequest
	stopped *contracts.StopCaptureRequest
}

func (k *kernel) GetCaptures(context.Context, *contracts.GetCapturesRequest, ...grpc.CallOption) (*contracts.QueryResult_IEnumerable_CaptureDetailsResponse, error) {
	return &contracts.QueryResult_IEnumerable_CaptureDetailsResponse{IsAuthorized: true, Data: k.held}, nil
}

func (k *kernel) SaveCapture(_ context.Context, in *contracts.SaveCaptureRequest, _ ...grpc.CallOption) (*contracts.CommandResult_SaveCaptureResponse, error) {
	k.calls = append(k.calls, "save")
	response := &contracts.SaveCaptureResponse{Messages: k.reject}
	if len(k.reject) == 0 {
		response.Capture = &contracts.CaptureDetailsResponse{Id: managedID.String(), Name: "Rates", Declaration: in.Declaration}
	}
	return &contracts.CommandResult_SaveCaptureResponse{IsAuthorized: true, Response: response}, nil
}

func (k *kernel) StartCapture(context.Context, *contracts.StartCaptureRequest, ...grpc.CallOption) (*contracts.CommandResult_StartCaptureResponse, error) {
	k.calls = append(k.calls, "start")
	return &contracts.CommandResult_StartCaptureResponse{IsAuthorized: true, Response: &contracts.StartCaptureResponse{}}, nil
}

func (k *kernel) StopCapture(_ context.Context, in *contracts.StopCaptureRequest, _ ...grpc.CallOption) (*contracts.CommandResult, error) {
	k.calls = append(k.calls, "stop")
	k.stopped = in
	return &contracts.CommandResult{IsAuthorized: true}, nil
}

func (k *kernel) DeleteCapture(context.Context, *contracts.DeleteCaptureRequest, ...grpc.CallOption) (*contracts.CommandResult, error) {
	k.calls = append(k.calls, "delete")
	return &contracts.CommandResult{IsAuthorized: true}, nil
}

func (k *kernel) CapturedEvents(_ context.Context, in *contracts.CapturedEventsRequest, _ ...grpc.CallOption) (*contracts.QueryResult_IEnumerable_CapturedEventResponse, error) {
	k.request = in
	return &contracts.QueryResult_IEnumerable_CapturedEventResponse{IsAuthorized: true, Data: k.events}, nil
}

func serviceFor(t *testing.T, k *kernel) *Service {
	t.Helper()
	return &Service{store: "store", client: k}
}

func definition(t *testing.T, text string) Definition {
	t.Helper()
	d, err := Definition{text: text}.WithID(managedID)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func held(status contracts.CaptureStatus, declaration string) *contracts.CaptureDetailsResponse {
	return &contracts.CaptureDetailsResponse{Id: managedID.String(), Name: "Rates", Declaration: declaration, Status: status}
}

func expectCalls(t *testing.T, k *kernel, want ...string) {
	t.Helper()
	if len(k.calls) != len(want) {
		t.Fatalf("calls = %v, want %v", k.calls, want)
	}
	for i := range want {
		if k.calls[i] != want[i] {
			t.Fatalf("calls = %v, want %v", k.calls, want)
		}
	}
}

func TestRegisterSavesAndStartsACaptureTheKernelDoesNotHold(t *testing.T) {
	k := &kernel{}
	if err := serviceFor(t, k).Register(context.Background(), definition(t, managedDeclaration), true); err != nil {
		t.Fatal(err)
	}
	expectCalls(t, k, "save", "start")
}

func TestRegisterLeavesARunningCaptureWithTheSameDeclarationAlone(t *testing.T) {
	k := &kernel{held: []*contracts.CaptureDetailsResponse{held(contracts.CaptureStatus_Started, managedDeclaration)}}
	if err := serviceFor(t, k).Register(context.Background(), definition(t, managedDeclaration), true); err != nil {
		t.Fatal(err)
	}
	expectCalls(t, k)
}

func TestRegisterStartsAStoppedCaptureWithTheSameDeclaration(t *testing.T) {
	k := &kernel{held: []*contracts.CaptureDetailsResponse{held(contracts.CaptureStatus_Stopped, managedDeclaration)}}
	if err := serviceFor(t, k).Register(context.Background(), definition(t, managedDeclaration), true); err != nil {
		t.Fatal(err)
	}
	expectCalls(t, k, "start")
}

func TestRegisterKeepsAStoppedCaptureStoppedWhenItShouldNotRun(t *testing.T) {
	k := &kernel{held: []*contracts.CaptureDetailsResponse{held(contracts.CaptureStatus_Stopped, managedDeclaration)}}
	if err := serviceFor(t, k).Register(context.Background(), definition(t, managedDeclaration), false); err != nil {
		t.Fatal(err)
	}
	expectCalls(t, k)
}

func TestRegisterStopsARunningCaptureWhoseDeclarationChangedBeforeSavingIt(t *testing.T) {
	k := &kernel{held: []*contracts.CaptureDetailsResponse{held(contracts.CaptureStatus_Started, "capture Rates\n  source api\n    api Old\n  key id\n")}}
	if err := serviceFor(t, k).Register(context.Background(), definition(t, managedDeclaration), true); err != nil {
		t.Fatal(err)
	}
	expectCalls(t, k, "stop", "save", "start")
	if got := k.stopped.CaptureId; got == nil || metadata.CorrelationID(managedID) != wire.Correlation(got) {
		t.Fatal("the stop did not address the capture by its identity")
	}
}

func TestRegisterDoesNotStartACaptureTheKernelRejected(t *testing.T) {
	k := &kernel{reject: []*contracts.CaptureValidationMessage{{Message: "nope", Line: 1, Column: 2}}}
	err := serviceFor(t, k).Register(context.Background(), definition(t, managedDeclaration), true)
	var rejected *ValidationError
	if !errors.As(err, &rejected) {
		t.Fatalf("err = %v, want a ValidationError", err)
	}
	expectCalls(t, k, "save")
}

func TestAStableIdentityCannotBeNil(t *testing.T) {
	if _, err := (Definition{text: managedDeclaration}).WithID(uuid.Nil); err == nil {
		t.Fatal("a nil identity was accepted")
	}
}

func TestListReadsWhatTheKernelHolds(t *testing.T) {
	k := &kernel{held: []*contracts.CaptureDetailsResponse{held(contracts.CaptureStatus_Started, managedDeclaration)}}
	captures, err := serviceFor(t, k).List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(captures) != 1 || captures[0].ID != managedID || captures[0].Name != "Rates" || !captures[0].Started {
		t.Fatalf("captures = %+v", captures)
	}
}

func TestListRefusesACaptureWithoutAGuid(t *testing.T) {
	k := &kernel{held: []*contracts.CaptureDetailsResponse{{Id: "rates"}}}
	if _, err := serviceFor(t, k).List(context.Background()); err == nil {
		t.Fatal("a capture without a GUID was accepted")
	}
}

func TestStopAndDeleteReachTheKernel(t *testing.T) {
	k := &kernel{}
	service := serviceFor(t, k)
	if err := service.Stop(context.Background(), managedID); err != nil {
		t.Fatal(err)
	}
	if err := service.Delete(context.Background(), managedID); err != nil {
		t.Fatal(err)
	}
	expectCalls(t, k, "stop", "delete")
}

func TestCapturedEventsCarryWhatTheCaptureAppended(t *testing.T) {
	k := &kernel{events: []*contracts.CapturedEventResponse{{
		Id: "42", Content: `{"rate":1.5}`,
		Context: &contracts.EventContext{
			EventType: &contracts.EventType{Id: "rate-observed"}, EventSourceId: "usd", SequenceNumber: 42,
			Occurred: &contracts.SerializableDateTimeOffset{Value: "2025-01-01T00:00:00+00:00"},
		},
	}}}

	events, err := serviceFor(t, k).CapturedEvents(context.Background(), "Rates", "Default", 10)
	if err != nil {
		t.Fatal(err)
	}
	if k.request.CaptureName != "Rates" || k.request.Namespace != "Default" || k.request.MaxEvents != 10 {
		t.Fatalf("request = %+v", k.request)
	}
	want := CapturedEvent{ID: "42", Content: `{"rate":1.5}`, EventTypeID: "rate-observed", EventSourceID: "usd", SequenceNumber: 42, Occurred: "2025-01-01T00:00:00+00:00"}
	if len(events) != 1 || events[0] != want {
		t.Fatalf("events = %+v", events)
	}
}

func TestCapturedEventsRefuseAMissingNameOrANegativeLimit(t *testing.T) {
	service := serviceFor(t, &kernel{})
	if _, err := service.CapturedEvents(context.Background(), "", "", 0); err == nil {
		t.Fatal("a missing name was accepted")
	}
	if _, err := service.CapturedEvents(context.Background(), "Rates", "", -1); err == nil {
		t.Fatal("a negative limit was accepted")
	}
}
