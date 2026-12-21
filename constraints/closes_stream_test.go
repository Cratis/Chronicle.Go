// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package constraints_test

import (
	"errors"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/constraints"
	"github.com/cratis/chronicle.go/events"
)

func TestClosesStreamRejectsInvalidDeclarations(t *testing.T) {
	closing, reopening := descriptor[Contact](t), descriptor[Removed](t)
	for name, builder := range map[string]*constraints.Builder{
		"blank name":             constraints.ClosesStream(" ", closing),
		"no closing types":       constraints.ClosesStream("close"),
		"empty descriptor":       constraints.ClosesStream("close", events.Descriptor{}),
		"blank stream ID path":   constraints.ClosesStream("close", closing).EventStreamIDFrom(" "),
		"missing on closing":     constraints.ClosesStream("close", closing).EventStreamIDFrom("absent"),
		"missing on reopening":   constraints.ClosesStream("close", closing).ReopenedBy(reopening).EventStreamIDFrom("phone.number"),
		"uniqueness-only option": constraints.ClosesStream("close", closing).WithMode(constraints.PerValue),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := builder.Build(); !errors.Is(err, chronicle.ErrInvalidConfiguration) {
				t.Fatalf("Build() error = %v, want invalid configuration", err)
			}
		})
	}
}

func TestClosesStreamDimensionsAndSnapshot(t *testing.T) {
	closing := descriptor[Contact](t)
	builder := constraints.ClosesStream("close", closing, closing)
	original := build(t, builder)
	custom := build(t, builder.PerEventSourceType().EventStreamIDFrom("phone.number"))
	if original.Kind() != constraints.ClosesStreamConstraint || len(original.EventTypes()) != 1 || original.StreamIDPath() != "" ||
		original.ClosingDimensions() != constraints.CloseByEventSourceID|constraints.CloseByEventStreamType|constraints.CloseByEventStreamID {
		t.Fatalf("unexpected default declaration: kind %v, mask %v, path %q", original.Kind(), original.ClosingDimensions(), original.StreamIDPath())
	}
	if custom.ClosingDimensions() != constraints.CloseByEventSourceType|constraints.CloseByEventStreamID || custom.StreamIDPath() != "phone.number" {
		t.Fatalf("unexpected explicit scope: mask %v, path %q", custom.ClosingDimensions(), custom.StreamIDPath())
	}
}
