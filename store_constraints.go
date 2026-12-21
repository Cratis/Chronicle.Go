// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"slices"

	"github.com/cratis/chronicle.go/constraints"
	constraintcontracts "github.com/cratis/chronicle.go/contracts/events/constraints"
	"github.com/cratis/chronicle.go/contracts/sequences"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/cratis/chronicle.go/internal/wire"
)

// Constraints returns a copy of the current desired definitions for this logical
// store, including published runtime additions awaiting acknowledgement.
func (s *EventStore) Constraints() []constraints.Definition {
	return slices.Clone(s.definitionRoot().snapshot.constraints)
}

func (s *EventStore) registerConstraints(ctx context.Context, g *generation, root *definitionRoot) error {
	definitions := root.snapshot.constraints
	if len(definitions) == 0 {
		return nil
	}
	request := &constraintcontracts.RegisterConstraintsRequest{EventStore: string(s.name)}
	for _, definition := range definitions {
		request.Constraints = append(request.Constraints, constraintContract(definition))
	}
	// This RPC returns Empty, not a CommandResult envelope. Its gRPC status is
	// the acknowledgement; absence of a response is not successful registration.
	transport := s.definitionTransport(g, root, false)
	transport.constraint = true
	result, err := constraintcontracts.NewConstraintsClient(transport).Register(ctx, request)
	if err != nil {
		return err
	}
	if result == nil {
		return faults.ErrProtocol
	}
	return nil
}

func constraintContract(d constraints.Definition) *constraintcontracts.Constraint {
	result := &constraintcontracts.Constraint{Name: d.Name(), Type: constraintcontracts.ConstraintType(d.Kind()),
		Definition: &constraintcontracts.OneOf_UniqueConstraintDefinition_UniqueEventTypeConstraintDefinition{}}
	for _, removal := range d.RemovalTypes() {
		result.RemovedWith = append(result.RemovedWith, string(removal.Ref().ID))
	}
	for _, sequence := range d.EventSequences() {
		result.EventSequences = append(result.EventSequences, string(sequence))
	}
	scope := d.Scope()
	if scope != (constraints.Scope{}) {
		result.Scope = &constraintcontracts.ConstraintScope{}
		if scope.PerEventSourceType {
			result.Scope.EventSourceType = "_scoped_"
		}
		if scope.PerEventStreamType {
			result.Scope.EventStreamType = "_scoped_"
		}
		if scope.PerEventStreamID {
			result.Scope.EventStreamId = "_scoped_"
		}
	}
	if d.Kind() == constraints.Unique {
		result.Definition.Value0 = uniqueConstraintContract(d)
	} else {
		unique := &constraintcontracts.UniqueEventTypeConstraintDefinition{}
		for _, event := range d.EventTypes() {
			unique.EventTypeIds = append(unique.EventTypeIds, string(event.Ref().ID))
		}
		result.Definition.Value1 = unique
	}
	return result
}

func uniqueConstraintContract(d constraints.Definition) *constraintcontracts.UniqueConstraintDefinition {
	unique := &constraintcontracts.UniqueConstraintDefinition{
		IgnoreCasing: d.IgnoresCasing(), Mode: constraintcontracts.UniqueConstraintMode(d.Mode()),
	}
	for _, field := range d.Fields() {
		unique.EventDefinitions = append(unique.EventDefinitions, &constraintcontracts.UniqueConstraintEventDefinition{EventTypeId: string(field.Event.Ref().ID), Properties: field.Properties})
	}
	return unique
}

func (s *EventStore) resolveConstraintMessages(reply any) {
	var violations []*sequences.ConstraintViolation
	switch result := reply.(type) {
	case *sequences.CommandResult_AppendResponse:
		if wire.CheckEnvelope(result) != nil {
			return // The sequence decoder reports envelope failures, without calling providers.
		}
		violations = result.GetResponse().GetConstraintViolations()
	case *sequences.CommandResult_AppendOnceResponse:
		if wire.CheckEnvelope(result) != nil {
			return
		}
		violations = result.GetResponse().GetConstraintViolations()
	case *sequences.CommandResult_AppendManyResponse:
		if wire.CheckEnvelope(result) != nil {
			return
		}
		violations = result.GetResponse().GetConstraintViolations()
	}
	if len(violations) == 0 {
		return
	}
	// The root is immutable. Run message providers after releasing Client.mu.
	definitions := s.definitionRoot().snapshot.constraints
	for _, violation := range violations {
		if violation != nil { // The sequence decoder rejects malformed responses.
			resolveConstraintViolation(violation, definitions)
		}
	}
}

func resolveConstraintViolation(violation *sequences.ConstraintViolation, definitions []constraints.Definition) {
	for _, definition := range definitions {
		if definition.Name() != violation.ConstraintName {
			continue
		}
		resolved := definition.ResolveMessage(constraints.Violation{
			EventTypeID: events.TypeID(violation.EventTypeId), SequenceNumber: events.SequenceNumber(violation.SequenceNumber),
			Type: constraints.Type(violation.ConstraintType), ConstraintName: violation.ConstraintName,
			Message: violation.Message, Details: violation.Details,
		})
		violation.Message = resolved.Message
		return
	}
}
