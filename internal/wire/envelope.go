// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package wire

import (
	"fmt"

	"github.com/cratis/chronicle.go/internal/faults"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// ValidationResult preserves kernel field validation diagnostics.
type ValidationResult struct {
	// Severity preserves the wire severity, including future values.
	Severity int32
	// Message is the kernel's diagnostic text.
	Message string
	// Members contains the affected field paths.
	Members []string
}

// EnvelopeError reports authorization, validation or execution failure despite OK gRPC status.
type EnvelopeError struct {
	// Authorized says whether the kernel authorized the operation.
	Authorized bool
	// AuthorizationFailureReason preserves the kernel's reason, if supplied.
	AuthorizationFailureReason string
	// ValidationResults preserves every validation diagnostic.
	ValidationResults []ValidationResult
	// ExceptionMessages preserves kernel exception messages (not stack traces).
	ExceptionMessages []string
}

func (e *EnvelopeError) Error() string { return "chronicle: kernel command/query envelope failed" }

// CheckEnvelope uses protobuf reflection because each upstream package defines
// a distinct envelope type with the same field contract. It never treats absence as success.
func CheckEnvelope(value proto.Message) error {
	envelope, fatal, err := readEnvelope(value)
	if err != nil {
		return err
	}
	if fatal {
		return envelope
	}
	return nil
}

// CheckQueryEnvelope checks a query answer as .NET QueryResult.IsSuccess does: any validation result, also a
// warning or information, means the data must not be read. CheckEnvelope accepts those two severities.
func CheckQueryEnvelope(value proto.Message) error {
	envelope, fatal, err := readEnvelope(value)
	if err != nil {
		return err
	}
	if fatal || len(envelope.ValidationResults) != 0 {
		return envelope
	}
	return nil
}

// readEnvelope decodes the envelope and says whether it reports a fatal failure.
func readEnvelope(value proto.Message) (envelope *EnvelopeError, fatal bool, _ error) {
	if value == nil || !value.ProtoReflect().IsValid() {
		return nil, false, faults.ErrProtocol
	}
	m := value.ProtoReflect()
	fields := m.Descriptor().Fields()
	authorized := fields.ByName("IsAuthorized")
	validation, exceptions := fields.ByName("ValidationResults"), fields.ByName("ExceptionMessages")
	if authorized == nil || validation == nil || exceptions == nil {
		return nil, false, fmt.Errorf("%w: expected command/query envelope", faults.ErrProtocol)
	}
	envelope = &EnvelopeError{Authorized: m.Get(authorized).Bool()}
	if reason := fields.ByName("AuthorizationFailureReason"); reason != nil {
		envelope.AuthorizationFailureReason = m.Get(reason).String()
	}
	fatal = envelope.readValidation(m.Get(validation).List(), !envelope.Authorized)
	envelope.readExceptions(m.Get(exceptions).List())
	return envelope, fatal || len(envelope.ExceptionMessages) != 0, nil
}

func (e *EnvelopeError) readExceptions(list protoreflect.List) {
	for i := 0; i < list.Len(); i++ {
		e.ExceptionMessages = append(e.ExceptionMessages, list.Get(i).String())
	}
}

// readValidation records every result and returns the seeded failure state, now true on any fatal result.
func (e *EnvelopeError) readValidation(list protoreflect.List, failure bool) bool {
	for i := 0; i < list.Len(); i++ {
		result := decodeValidation(list.Get(i).Message())
		e.ValidationResults = append(e.ValidationResults, result)
		failure = failure || result.isFatal()
	}
	return failure
}

func (r ValidationResult) isFatal() bool {
	// Only Information (1) and Warning (2) are non-fatal across the envelopes.
	return r.Severity != 1 && r.Severity != 2
}

func decodeValidation(item protoreflect.Message) ValidationResult {
	f := item.Descriptor().Fields()
	result := ValidationResult{Severity: int32(item.Get(f.ByName("Severity")).Enum()), Message: item.Get(f.ByName("Message")).String()}
	members := item.Get(f.ByName("Members")).List()
	for i := 0; i < members.Len(); i++ {
		result.Members = append(result.Members, members.Get(i).String())
	}
	return result
}

// RequireMessage checks presence, not a proto3 getter's default value.
func RequireMessage(value proto.Message, name protoreflect.Name) error {
	if value == nil || !value.ProtoReflect().IsValid() {
		return faults.ErrProtocol
	}
	m := value.ProtoReflect()
	field := m.Descriptor().Fields().ByName(name)
	if field == nil || !m.Has(field) {
		return fmt.Errorf("%w: missing %s", faults.ErrProtocol, name)
	}
	return nil
}
