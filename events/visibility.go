// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package events

import "strconv"

// Visibility is the declared public/private contract of an event type.
type Visibility uint8

const (
	// VisibilityUnspecified is the zero value. Registration keeps any visibility
	// already stored by the kernel.
	VisibilityUnspecified Visibility = iota
	// VisibilityPrivate marks an event type that cannot be appended to the outbox.
	VisibilityPrivate
	// VisibilityPublic marks an event type that cannot be appended to the event log.
	VisibilityPublic
)

// String returns the visibility name or a decimal value for an unknown visibility.
func (v Visibility) String() string {
	switch v {
	case VisibilityUnspecified:
		return "Unspecified"
	case VisibilityPrivate:
		return "Private"
	case VisibilityPublic:
		return "Public"
	default:
		return strconv.Itoa(int(v))
	}
}

// WithPublic declares an event type public: the kernel permits it on the outbox
// and refuses it on the event log. It matches C# [Public] and .Public().
func WithPublic() TypeOption { return withVisibility(VisibilityPublic) }

// WithPrivate declares an event type private: the kernel refuses it on the
// outbox. It matches C# .Private(). Use it to undo a previous public registration;
// omitting the visibility option preserves the stored value.
func WithPrivate() TypeOption { return withVisibility(VisibilityPrivate) }

func withVisibility(visibility Visibility) TypeOption {
	return func(c *typeConfig) {
		c.visibilityConflict = c.visibilityConflict || (c.visibility != VisibilityUnspecified && c.visibility != visibility)
		c.visibility = visibility
	}
}

// Visibility returns the declared visibility, not inferred from SourceStore.
// It is Unspecified when neither visibility option was given on the current generation.
func (d Descriptor) Visibility() Visibility { return d.visibility }
