// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/cratis/chronicle.go/constraints"
	"github.com/cratis/chronicle.go/contracts/clients"
	constraintcontracts "github.com/cratis/chronicle.go/contracts/events/constraints"
	"github.com/cratis/chronicle.go/contracts/sequences"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/eventsequences"
	"google.golang.org/protobuf/proto"
)

func TestClosesStreamRegistrationMatchesKernelContract(t *testing.T) {
	for _, via := range []string{"static", "runtime", "factory"} {
		t.Run(via, func(t *testing.T) {
			registry := NewRegistry()
			closing := constraintEvent[EmailReserved](t, registry, "stream-closed")
			reopening := constraintEvent[EmailChanged](t, registry, "stream-reopened")
			definition, err := constraints.ClosesStream("end", closing).ReopenedBy(reopening, reopening).
				PerEventSourceType().EventStreamIDFrom("tenant").ForEventLog().WithMessage("Closed at {ClosedAtSequenceNumber}").Build()
			if err != nil {
				t.Fatal(err)
			}
			switch via {
			case "static":
				err = registry.AddConstraint(definition)
			case "factory":
				err = RegisterConstraintFactory(registry, []string{"end"}, func() struct{} { return struct{}{} }, func(context.Context, struct{}) ([]constraints.Definition, error) {
					return []constraints.Definition{definition}, nil
				})
			}
			if err != nil {
				t.Fatal(err)
			}
			requests := make(chan *constraintcontracts.RegisterConstraintsRequest, 1)
			kernel := &supervisedKernel{
				compatibility: &clients.CompatibilityResponse{IsCompatible: true, Capabilities: []string{"closes-stream-constraints"}},
				registerConstraints: func(_ context.Context, req *constraintcontracts.RegisterConstraintsRequest) error {
					requests <- req
					return nil
				},
			}
			client, ctx := supervisionClient(t, kernel, WithRegistry(registry))
			store, err := client.EventStore(ctx, "closing-store")
			if err != nil {
				t.Fatal(err)
			}
			if via == "runtime" {
				registration, err := store.RegisterConstraint(ctx, definition)
				if err != nil || !registration.Published {
					t.Fatalf("RegisterConstraint: %+v, %v", registration, err)
				}
			}
			// v19.261.2 sends ClosesStream alongside the legacy Definition union,
			// not as a member of it. Source type and stream ID are bits 2 and 8.
			want := &constraintcontracts.RegisterConstraintsRequest{EventStore: "closing-store", Constraints: []*constraintcontracts.Constraint{{
				Name: "end", Type: constraintcontracts.ConstraintType_ClosesStream, EventSequences: []string{"event-log"},
				ClosesStream: &constraintcontracts.ClosesStreamConstraintDefinition{
					EventTypeIds: []string{"stream-closed"}, Dimensions: 10, ReopenedBy: []string{"stream-reopened"}, EventStreamIdFrom: "tenant",
				},
			}}}
			select {
			case got := <-requests:
				if !proto.Equal(got, want) {
					t.Fatalf("request = %v; want %v", got, want)
				}
			case <-ctx.Done():
				t.Fatal("no constraint registration received")
			}
		})
	}
}

func TestClosesStreamRefusesUnadvertisedCapabilityBeforeRegistration(t *testing.T) {
	for _, runtime := range []bool{false, true} {
		name := "static"
		if runtime {
			name = "runtime"
		}
		t.Run(name, func(t *testing.T) {
			registry := NewRegistry()
			closing := constraintEvent[EmailReleased](t, registry, "stream-closed")
			definition, err := constraints.ClosesStream("end", closing).Build()
			if err != nil {
				t.Fatal(err)
			}
			if !runtime {
				if err = registry.AddConstraint(definition); err != nil {
					t.Fatal(err)
				}
			}
			var constraintsCalls atomic.Int32
			kernel := &supervisedKernel{registerConstraints: func(context.Context, *constraintcontracts.RegisterConstraintsRequest) error {
				constraintsCalls.Add(1)
				return nil
			}}
			client, ctx := supervisionClient(t, kernel, WithRegistry(registry))
			store, err := client.EventStore(ctx, "old-kernel")
			if runtime {
				if err != nil {
					t.Fatal(err)
				}
				var result ConstraintRegistration
				result, err = store.RegisterConstraint(ctx, definition)
				if result.Published || len(store.Constraints()) != 0 {
					t.Fatal("the unsupported definition was published")
				}
			} else if store != nil || kernel.registrations.Load() != 0 {
				t.Fatal("registered events or published a store on an unsupported kernel")
			}
			if !errors.Is(err, ErrUnsupported) || constraintsCalls.Load() != 0 {
				t.Fatalf("error = %v, constraint RPC count = %d", err, constraintsCalls.Load())
			}
		})
	}
}

func TestClosesStreamViolationRemainsInspectable(t *testing.T) {
	registry := NewRegistry()
	closing := constraintEvent[EmailReleased](t, registry, "stream-closed")
	addConstraint(t, registry, constraints.ClosesStream("end", closing).WithMessageProvider(func(v constraints.Violation) string {
		if v.Type == constraints.StreamClosed {
			return "Closed at {ClosedAtSequenceNumber}"
		}
		return ""
	}))
	want := []constraints.Violation{
		{EventTypeID: "stream-closed", SequenceNumber: 7, Type: constraints.StreamClosed, ConstraintName: "closed-stream", Message: "Closed at 7", Details: map[string]string{constraints.ClosedBy: "end", constraints.ClosedAtSequenceNumber: "7"}},
		{EventTypeID: "stream-closed", SequenceNumber: 9, Type: constraints.StreamClosed, ConstraintName: "closed-stream", Message: "kernel message", Details: map[string]string{constraints.ClosedBy: "", constraints.ClosedAtSequenceNumber: "9"}},
		{EventTypeID: "stream-closed", SequenceNumber: events.Unavailable, Type: constraints.ClosesStreamConstraint, ConstraintName: "end", Message: "invalid scope", Details: map[string]string{constraints.PropertyName: ""}},
	}
	kernel := &supervisedKernel{
		compatibility: &clients.CompatibilityResponse{IsCompatible: true, Capabilities: []string{"closes-stream-constraints"}},
		appendMany: func(*sequences.AppendManyRequest) *sequences.CommandResult_AppendManyResponse {
			return &sequences.CommandResult_AppendManyResponse{IsAuthorized: true, Response: &sequences.AppendManyResponse{
				HasConstraintViolations: true,
				ConstraintViolations: []*sequences.ConstraintViolation{
					{EventTypeId: "stream-closed", SequenceNumber: 7, ConstraintType: 4, ConstraintName: "closed-stream", Message: "kernel message", Details: map[string]string{"ClosedBy": "end", "ClosedAtSequenceNumber": "7"}},
					{EventTypeId: "stream-closed", SequenceNumber: 9, ConstraintType: 4, ConstraintName: "closed-stream", Message: "kernel message", Details: map[string]string{"ClosedBy": "", "ClosedAtSequenceNumber": "9"}},
					{EventTypeId: "stream-closed", SequenceNumber: uint64(events.Unavailable), ConstraintType: 5, ConstraintName: "end", Message: "invalid scope", Details: map[string]string{"PropertyName": ""}},
				},
			}}
		},
	}
	client, ctx := supervisionClient(t, kernel, WithRegistry(registry))
	store, err := client.EventStore(ctx, "closure-violations")
	if err != nil {
		t.Fatal(err)
	}
	result, err := store.EventLog().AppendMany(ctx, "source", []any{EmailReleased{}},
		eventsequences.WithScope(eventsequences.Scope{Expectation: eventsequences.NoCheck()}))
	if err != nil {
		t.Fatal(err)
	}
	var rejected *eventsequences.ConstraintError
	if result.Disposition != eventsequences.Rejected || !errors.As(result.Err(), &rejected) ||
		!reflect.DeepEqual(result.ConstraintViolations, want) || !reflect.DeepEqual(rejected.Violations, want) {
		t.Fatalf("append result = %+v; result error = %v", result, result.Err())
	}
}
