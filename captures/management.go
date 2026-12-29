// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package captures

import (
	"context"
	"fmt"
	"io"

	contracts "github.com/cratis/chronicle.go/contracts/captures"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/internal/wire"
	"github.com/cratis/chronicle.go/metadata"
	"github.com/google/uuid"
)

// Capture is a capture the kernel holds, running or not.
type Capture struct {
	// ID is the identifier the capture is held under.
	ID uuid.UUID
	// Name is the display name, as the declaration named it.
	Name string
	// Declaration is the Capture Declaration Language text that defines it.
	Declaration string
	// Started reports whether the capture is currently pulling anything in.
	Started bool
}

// CapturedEvent is an event a capture appended, as read back from the event log.
type CapturedEvent struct {
	// ID is the identity of the event within its capture, which is its sequence number.
	ID string
	// Content is the JSON representation of the event. It can hold captured personal data; treat it as sensitive.
	Content string
	// EventTypeID is the identifier of the event's type.
	EventTypeID string
	// EventSourceID is the event source the event was appended for.
	EventSourceID string
	// SequenceNumber is the position of the event in the event log.
	SequenceNumber uint64
	// Occurred is when the event was appended, as the ISO 8601 text the kernel returned.
	Occurred string
}

// List returns every capture the event store holds, running or not, in the order
// the kernel returns them.
func (s *Service) List(ctx context.Context) ([]Capture, error) {
	result, err := s.client.GetCaptures(ctx, &contracts.GetCapturesRequest{EventStore: string(s.store)})
	if err != nil {
		return nil, err
	}
	if err = wire.CheckQueryEnvelope(result); err != nil {
		return nil, err
	}
	return toCaptures(result.Data)
}

// Observe delivers the full set of captures on every change until ctx is done,
// the stream ends, or handle returns an error, which Observe returns. A canceled
// ctx ends the observation with nil. Use it rather than polling List.
func (s *Service) Observe(ctx context.Context, handle func([]Capture) error) error {
	if handle == nil {
		return invalid("capture observer required")
	}
	stream, err := s.client.ObserveCaptures(ctx, &contracts.ObserveCapturesRequest{EventStore: string(s.store)})
	if err != nil {
		return err
	}
	for {
		result, err := stream.Recv()
		if err != nil {
			if ctx.Err() != nil || err == io.EOF {
				return nil
			}
			return err
		}
		if err = wire.CheckQueryEnvelope(result); err != nil {
			return err
		}
		captures, err := toCaptures(result.Data)
		if err != nil {
			return err
		}
		if err = handle(captures); err != nil {
			return err
		}
	}
}

// Start starts the capture held under id, so it begins appending what its source
// produces. It returns a *ValidationError when the kernel could not start it.
func (s *Service) Start(ctx context.Context, id uuid.UUID) error {
	result, err := s.client.StartCapture(ctx, &contracts.StartCaptureRequest{EventStore: string(s.store), CaptureId: wire.Guid(metadata.CorrelationID(id))})
	if err != nil {
		return err
	}
	if err = wire.CheckEnvelope(result); err != nil {
		return err
	}
	if result.Response == nil {
		return faults.ErrProtocol
	}
	return checkMessages(result.Response.Messages)
}

// Stop stops the capture held under id. It stays saved and can be started again.
func (s *Service) Stop(ctx context.Context, id uuid.UUID) error {
	result, err := s.client.StopCapture(ctx, &contracts.StopCaptureRequest{EventStore: string(s.store), CaptureId: wire.Guid(metadata.CorrelationID(id))})
	if err != nil {
		return err
	}
	return wire.CheckEnvelope(result)
}

// Delete removes the capture held under id entirely. Events it already appended
// are facts and stay exactly where they are.
func (s *Service) Delete(ctx context.Context, id uuid.UUID) error {
	result, err := s.client.DeleteCapture(ctx, &contracts.DeleteCaptureRequest{EventStore: string(s.store), CaptureId: wire.Guid(metadata.CorrelationID(id))})
	if err != nil {
		return err
	}
	return wire.CheckEnvelope(result)
}

// CapturedEvents returns the events the capture named captureName appended into
// namespace, most recent first. An empty namespace is the default namespace, and
// maxEvents of zero leaves the limit to the kernel, which returns 200.
func (s *Service) CapturedEvents(ctx context.Context, captureName, namespace string, maxEvents int) ([]CapturedEvent, error) {
	if captureName == "" || maxEvents < 0 {
		return nil, invalid("capture name required and maxEvents must not be negative")
	}
	result, err := s.client.CapturedEvents(ctx, &contracts.CapturedEventsRequest{
		EventStore: string(s.store), CaptureName: captureName, Namespace: namespace, MaxEvents: int32(min(maxEvents, 1<<31-1))})
	if err != nil {
		return nil, err
	}
	if err = wire.CheckQueryEnvelope(result); err != nil {
		return nil, err
	}
	events := make([]CapturedEvent, 0, len(result.Data))
	for _, item := range result.Data {
		if item == nil {
			return nil, faults.ErrProtocol
		}
		event := CapturedEvent{ID: item.Id, Content: item.Content}
		if eventContext := item.Context; eventContext != nil {
			event.EventSourceID, event.SequenceNumber = eventContext.EventSourceId, eventContext.SequenceNumber
			if eventContext.EventType != nil {
				event.EventTypeID = eventContext.EventType.Id
			}
			if eventContext.Occurred != nil {
				event.Occurred = eventContext.Occurred.Value
			}
		}
		events = append(events, event)
	}
	return events, nil
}

// Register makes the kernel hold d under its ID and, when start is set, run it.
// Give d a stable ID with Definition.WithID, because Build assigns a random one and
// a capture registered under a new ID on every start-up is a new capture each time.
// Repeating it for the same ID is safe: a capture the kernel already holds with the same
// declaration is left alone, and started if it should run and is not. One whose
// declaration changed is stopped first, because the kernel refuses to change a
// started capture, then saved and, when start is set, started again.
//
// Registration is not atomic. A failure after the stop leaves the capture stopped;
// call Register again to finish. Source authorization returns ErrUnsupported
// before dispatch, as it does for Save.
func (s *Service) Register(ctx context.Context, d Definition, start bool) error {
	if d.text == "" {
		return invalid("capture definition required")
	}
	if _, present := d.Authorization(); present {
		return unsupportedAuthorizationSubmission()
	}
	held, err := s.List(ctx)
	if err != nil {
		return err
	}
	var current *Capture
	for i := range held {
		if held[i].ID == d.id {
			current = &held[i]
			break
		}
	}
	if current != nil && current.Declaration == d.text {
		if start && !current.Started {
			return s.Start(ctx, d.id)
		}
		return nil
	}
	if current != nil && current.Started {
		if err = s.Stop(ctx, d.id); err != nil {
			return fmt.Errorf("stop the capture before replacing its declaration: %w", err)
		}
	}
	if err = s.Save(ctx, d); err != nil {
		return err
	}
	if start {
		return s.Start(ctx, d.id)
	}
	return nil
}

func toCaptures(details []*contracts.CaptureDetailsResponse) ([]Capture, error) {
	captures := make([]Capture, 0, len(details))
	for _, item := range details {
		if item == nil {
			return nil, faults.ErrProtocol
		}
		id, err := uuid.Parse(item.Id)
		if err != nil {
			return nil, faults.ErrProtocol
		}
		captures = append(captures, Capture{ID: id, Name: item.Name, Declaration: item.Declaration, Started: item.Status == contracts.CaptureStatus_Started})
	}
	return captures, nil
}
