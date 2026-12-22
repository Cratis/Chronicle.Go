// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package events

import (
	"crypto/sha256"
	"encoding/json"
	"time"

	"github.com/cratis/chronicle.go/branches"
	"github.com/cratis/chronicle.go/identities"
	"github.com/cratis/chronicle.go/internal/kernelcapability"
	"github.com/cratis/chronicle.go/metadata"
)

// Appended owns raw JSON and metadata returned by an event read. Reads do not
// guess a Go type or generation. Decode and Appended.Decode use a client catalog's
// generation codecs; original and alternate representations remain available.
type Appended struct {
	// ID is the kernel's event identifier.
	ID string
	// Context describes the persisted event and selected store coordinates.
	Context Context
	// Content is the current JSON representation, independent of catalog registration.
	Content json.RawMessage
	// OriginalContent is the original JSON, or nil when absent on the wire.
	OriginalContent json.RawMessage
	// Revisions is the ordered revision history returned by the kernel.
	Revisions []Revision
	// GenerationalContent holds the available representations keyed by generation.
	GenerationalContent map[Generation]json.RawMessage

	release *releasedGenerations
}

type releasedGenerations struct {
	proof     kernelcapability.GenerationRelease
	delivered TypeRef
	content   map[Generation][sha256.Size]byte
}

// WithGenerationRelease stamps only alternate representations registered by the
// SDK on the connection that supplied them. The stamp does not trust subsequent
// changes to caller-owned event data. A zero proof removes the stamp.
func (a Appended) WithGenerationRelease(proof kernelcapability.GenerationRelease, catalog *Catalog) Appended {
	a.release = nil
	if !proof.Verified() || catalog == nil || len(a.GenerationalContent) == 0 {
		return a
	}
	a.release = &releasedGenerations{proof: proof, delivered: a.Context.EventType, content: make(map[Generation][sha256.Size]byte)}
	for generation, content := range a.GenerationalContent {
		ref := TypeRef{ID: a.Context.EventType.ID, Generation: generation}
		if _, ok := catalog.LookupRef(ref); ok {
			a.release.content[generation] = sha256.Sum256(content)
		}
	}
	return a
}

// GenerationRelease returns SDK-internal evidence for an unchanged alternate
// representation whose event type and generation were registered by the client.
func (a Appended) GenerationRelease(ref TypeRef) kernelcapability.GenerationRelease {
	if a.release != nil && a.release.delivered == a.Context.EventType && ref.ID == a.Context.EventType.ID {
		if digest, ok := a.release.content[ref.Generation]; ok && digest == sha256.Sum256(a.GenerationalContent[ref.Generation]) {
			return a.release.proof
		}
	}
	return kernelcapability.GenerationRelease{}
}

// UnmarshalJSON decodes the public fields without trusting any release evidence,
// even when the receiver previously held a stamped value.
func (a *Appended) UnmarshalJSON(data []byte) error {
	type fields Appended
	a.release = nil
	return json.Unmarshal(data, (*fields)(a))
}

// Context contains persisted event metadata. Its slices and maps belong to the
// read result, not shared client state; callers may modify their own result.
type Context struct {
	// Store identifies the logical event store.
	Store metadata.StoreName
	// Namespace identifies the isolated namespace.
	Namespace metadata.Namespace
	// Sequence identifies the event sequence.
	Sequence SequenceID
	// EventType identifies the representation delivered to the consumer.
	EventType TypeRef
	// AppendedGeneration is the original append generation, independent of the
	// delivered representation. Zero means unknown for older persisted events.
	AppendedGeneration Generation
	// Tombstone preserves the kernel's tombstone type flag.
	Tombstone bool
	// SourceType classifies the event source.
	SourceType SourceType
	// EventSource is the registered source name that attributed the event. It is
	// empty for events appended without one, including all older events.
	EventSource SourceName
	// SourceID identifies the event source.
	SourceID SourceID
	// StreamType classifies the stream.
	StreamType StreamType
	// StreamID identifies the stream independently of the source.
	StreamID StreamID
	// SequenceNumber is the sequence-wide position; zero is a valid first event.
	SequenceNumber SequenceNumber
	// Occurred is the persisted occurrence timestamp with its numeric offset.
	Occurred time.Time
	// CorrelationID identifies the operation that appended this event.
	CorrelationID metadata.CorrelationID
	// Causation is the ordered audit chain, including per-entry additions.
	Causation []metadata.Causation
	// CausedBy is the actor and its ordered on-behalf-of chain.
	CausedBy identities.Identity
	// Tags contains ordinary event tags.
	Tags []Tag
	// NamedTags preserves structured exact name/value pairs.
	NamedTags []NamedTag
	// Subject is the compliance subject, defaulting to SourceID if absent.
	Subject Subject
	// Hash is the kernel's persisted content hash.
	Hash string
	// ObservationState preserves the wire state, including future values.
	ObservationState ObservationState
	// CompensationFor is the position of the event this event compensates for.
	// It is nil for an ordinary event. The wire carries a plain unsigned value in
	// which zero means "none", so a compensation of the event at position zero
	// cannot be told apart from an ordinary event and reads as nil.
	CompensationFor *SequenceNumber
	// Rehearsal is the rehearsal the event was appended in. It is empty for an
	// event appended in production, including all events from older kernels.
	Rehearsal branches.RehearsalName
	// Branch is the branch the event was appended in, or nil for an event that was
	// not appended in a branch, including all events from older kernels.
	Branch *branches.Reference
}

// BranchTarget converts the wire's branch name and id to the optional reference
// of Context.Branch. An empty name means the event was not appended in a branch.
func BranchTarget(name, id string) *branches.Reference {
	if name == "" {
		return nil
	}
	return &branches.Reference{Name: branches.Name(name), ID: branches.ID(id)}
}

// CompensationTarget converts the wire's compensation position to its optional
// form; see Context.CompensationFor for the zero-valued limitation.
func CompensationTarget(wire uint64) *SequenceNumber {
	if wire == 0 {
		return nil
	}
	target := SequenceNumber(wire)
	return &target
}

// ObservationState is the kernel's observation classification.
type ObservationState int32

const (
	// ObservationNone represents no observation classification.
	ObservationNone ObservationState = iota
	// ObservationInitial represents ordinary observation.
	ObservationInitial
	// ObservationReplay represents replay observation.
	ObservationReplay
)

// Revision preserves one historical revision without discarding its audit metadata.
type Revision struct {
	// Generation identifies the revision's schema generation.
	Generation Generation
	// CorrelationID identifies the revision operation.
	CorrelationID metadata.CorrelationID
	// CausedBy identifies the actor responsible for the revision.
	CausedBy identities.Identity
	// Occurred is the revision timestamp.
	Occurred time.Time
	// Content is the revision's JSON representation.
	Content json.RawMessage
}
