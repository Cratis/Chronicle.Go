// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package readmodels

import (
	"fmt"
	"slices"
	"strings"

	"github.com/cratis/chronicle.go/internal/faults"
)

// ExternalService selects an external HTTP or gRPC service as the storage of a
// read model or reducer. Nothing is materialized in Chronicle: the kernel reads the
// state back through the service's read operation, writes it through the upsert
// and remove operations, and the model has the shape the service expects.
// Declare the service and its operations with the externalservices package.
const ExternalService SinkType = "ExternalService"

// ExternalServiceReplay says whether the kernel may replay an observer whose
// read model is stored in an external service. It is a policy that can only narrow what the write
// operations allow: whether repeating a write leaves the same result is declared on each operation,
// see the externalservices package.
type ExternalServiceReplay uint8

const (
	// ReplayDerived is the default and means replay is not stated: the kernel allows it when every write operation the
	// sink uses is idempotent, and otherwise makes the observer non-replayable.
	ReplayDerived ExternalServiceReplay = iota
	// ReplayAllowed lets the kernel replay the observer. Every write is sent again with the same idempotency key.
	// The kernel refuses the registration when a write operation the sink uses is not idempotent.
	ReplayAllowed
	// ReplayDisallowed makes the observer non-replayable, for projections and reducers alike.
	ReplayDisallowed
)

// ExternalServiceSink names the external service and the operations that store a model.
// It is a plain value: copying it detaches it.
type ExternalServiceSink struct {
	// Service is the name of a registered external service.
	Service string
	// Upsert names the operation that writes the state. Required.
	Upsert string
	// Remove names the operation that removes the state. Empty means removals are refused.
	Remove string
	// Read names the operation that reads the previous state back. Required.
	Read string
	// Replay says whether the observer can be replayed. The zero value, ReplayDerived, follows the write operations.
	Replay ExternalServiceReplay
}

// ExternalServiceTarget names a further external service a model is written to, and the operations to use on it.
type ExternalServiceTarget struct {
	// Service is the name of a registered external service.
	Service string
	// Upsert names the operation that writes the state. Required.
	Upsert string
	// Read names the operation that reads the previous state back. Required.
	Read string
	// Remove names the operation that removes the state. Empty means removals are refused.
	Remove string
}

// ExternalServiceSinkOption configures an ExternalServiceSink. Nil options are invalid.
type ExternalServiceSinkOption func(*ExternalServiceSink)

// WithRemoveOperation names the operation that removes the state. Without it a removal fails the partition with an explicit reason.
func WithRemoveOperation(name string) ExternalServiceSinkOption {
	return func(s *ExternalServiceSink) { s.Remove = name }
}

// AllowReplay states that the observer can be replayed. It adds nothing the write operations do not already allow:
// the kernel refuses the registration when a write operation the sink uses is not idempotent. Without it replay is
// derived from the operations.
func AllowReplay() ExternalServiceSinkOption {
	return func(s *ExternalServiceSink) { s.Replay = ReplayAllowed }
}

// DisallowReplay makes the observer non-replayable. Without it replay is derived from the write operations.
func DisallowReplay() ExternalServiceSinkOption {
	return func(s *ExternalServiceSink) { s.Replay = ReplayDisallowed }
}

// ThenWriteToExternalService also writes the state of a model that WithExternalServiceSink stores to a further external
// service, after the services already named. Give it once per service, in the order they are to be written; a removal
// goes in the reverse order, so a resource that depends on another is removed before the one it depends on. Every
// service needs a read operation and a service can be named only once.
func ThenWriteToExternalService(target ExternalServiceTarget) ModelOption {
	return func(c *modelConfig) { c.externalThen = append(c.externalThen, target) }
}

// WithExternalServiceSink stores the model in a registered external service, naming the
// operations by their names on the service. The upsert and read operations are required, and
// the read operation is how a stateful read model or reducer gets its previous state. Compliance-bearing
// models are refused, as are passive models and models that also list a Chronicle sink.
// Reading a whole collection, watching and materialized windows are unavailable for these models.
func WithExternalServiceSink(service, upsert, read string, options ...ExternalServiceSinkOption) ModelOption {
	sink := ExternalServiceSink{Service: service, Upsert: upsert, Read: read}
	failed := false
	for _, option := range options {
		if option == nil {
			failed = true
			continue
		}
		option(&sink)
	}
	return func(c *modelConfig) {
		c.sink, c.sinkExplicit = Sink{Type: ExternalService, ExternalService: sink}, true
		c.externalOptionInvalid = failed
	}
}

func (s ExternalServiceSink) validate() error {
	switch {
	case blank(s.Service):
		return invalid("external service sink requires a service name")
	case blank(s.Upsert):
		return invalid("external service sink requires an upsert operation")
	case blank(s.Read):
		return invalid("external service sink requires a read operation, the service is the storage")
	case s.Replay > ReplayDisallowed:
		return invalid("unknown external service replay setting")
	}
	return nil
}

func validateFurtherServices(first string, then []ExternalServiceTarget) error {
	names := map[string]bool{strings.TrimSpace(first): true}
	for _, target := range then {
		switch {
		case blank(target.Service):
			return invalid("a further external service of the sink requires a service name")
		case blank(target.Upsert):
			return invalid("a further external service of the sink requires an upsert operation")
		case blank(target.Read):
			return invalid("a further external service of the sink requires a read operation")
		case names[strings.TrimSpace(target.Service)]:
			return invalid("an external service sink names the same service more than once")
		}
		names[strings.TrimSpace(target.Service)] = true
	}
	return nil
}

// ExternalServiceTargets returns the further external services the model is written to, in order after the first,
// or nil when there are none. It is a copy.
func (d Descriptor) ExternalServiceTargets() []ExternalServiceTarget {
	if d.definition == nil || d.definition.config.sink.Type != ExternalService {
		return nil
	}
	return slices.Clone(d.definition.config.externalThen)
}

func blank(value string) bool { return strings.TrimSpace(value) == "" }

// ExternalServiceSink returns the external service of the model's sink, and whether the model is stored in one.
func (d Descriptor) ExternalServiceSink() (ExternalServiceSink, bool) {
	if d.definition == nil || d.definition.config.sink.Type != ExternalService {
		return ExternalServiceSink{}, false
	}
	return d.definition.config.sink.ExternalService, true
}

// Replayable reports whether the kernel may replay the observer of this model.
// It is false for a model stored in an external service that disallows replay. When replay is derived the answer
// depends on the idempotency of the write operations, which only the kernel knows, so it reports true here.
func (d Descriptor) Replayable() bool {
	sink, external := d.ExternalServiceSink()
	return !external || sink.Replay != ReplayDisallowed
}

func (d Descriptor) refuseListing(what string) error {
	if d.Sink().Type == ExternalService {
		return fmt.Errorf("%w: %s is unavailable for a model stored in an external service", faults.ErrUnsupported, what)
	}
	return nil
}
