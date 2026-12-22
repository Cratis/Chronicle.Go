// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package events_test

import (
	"errors"
	"testing"

	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/faults"
)

type visibilityEvent struct{ Value string }
type previousVisibilityEvent struct{ OldValue string }

func TestEventVisibilityDeclarations(t *testing.T) {
	for _, test := range []struct {
		name    string
		options []events.TypeOption
		want    events.Visibility
		invalid bool
	}{
		{name: "undeclared", want: events.VisibilityUnspecified},
		{name: "source store only", options: []events.TypeOption{events.WithSourceStore("producer")}, want: events.VisibilityUnspecified},
		{name: "repeated public", options: []events.TypeOption{events.WithPublic(), events.WithPublic()}, want: events.VisibilityPublic},
		{name: "repeated private", options: []events.TypeOption{events.WithPrivate(), events.WithPrivate()}, want: events.VisibilityPrivate},
		{name: "conflicting public then private", options: []events.TypeOption{events.WithPublic(), events.WithPrivate()}, invalid: true},
		{name: "conflicting private then public", options: []events.TypeOption{events.WithPrivate(), events.WithPublic()}, invalid: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			declared, err := events.Define[visibilityEvent](test.options...)
			if test.invalid {
				if !errors.Is(err, faults.ErrInvalidConfiguration) {
					t.Fatalf("error = %v, want invalid configuration", err)
				}
				return
			}
			if err != nil || declared.Descriptor().Visibility() != test.want {
				t.Fatalf("visibility = %v, error = %v, want %v", declared.Descriptor().Visibility(), err, test.want)
			}
		})
	}
}

func TestHistoricalEventVisibilityFollowsCurrentGeneration(t *testing.T) {
	current, err := events.Define[visibilityEvent](events.WithGeneration(2), events.WithPublic())
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		options []events.TypeOption
		invalid bool
	}{
		{name: "inherited"},
		{name: "explicit match", options: []events.TypeOption{events.WithPublic()}},
		{name: "conflict", options: []events.TypeOption{events.WithPrivate()}, invalid: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			previous, err := events.DefineGeneration[previousVisibilityEvent](current, 1, test.options...)
			if test.invalid {
				if !errors.Is(err, faults.ErrInvalidConfiguration) {
					t.Fatalf("error = %v, want invalid configuration", err)
				}
				return
			}
			if err != nil || previous.Descriptor().Visibility() != events.VisibilityPublic {
				t.Fatalf("visibility = %v, error = %v, want public", previous.Descriptor().Visibility(), err)
			}
		})
	}
}
