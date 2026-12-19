// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package observerruntime_test

import (
	"encoding/json"
	"testing"

	"github.com/cratis/chronicle.go/compliance"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/observerruntime"
)

type GenerationContent struct{ Value string }

// The kernel releases protected values in every generation (Chronicle#4623), so
// protection does not change which representation an observer receives.
func TestObserverGenerationContentSelection(t *testing.T) {
	for _, classification := range []compliance.Classification{{}, {PII: true}, {Encrypted: true}} {
		for _, tc := range []struct {
			name           string
			generation     events.Generation
			alternate      bool
			want           string
			wantGeneration events.Generation
		}{
			{"current", 1, true, "released", 1},
			{"alternate", 2, true, "alternate-released", 1},
			{"fallback", 2, false, "released", 2},
		} {
			t.Run(tc.name, func(t *testing.T) {
				event, err := events.Define[GenerationContent](events.WithProtection(compliance.Property("Value", classification)))
				if err != nil {
					t.Fatal(err)
				}
				ec := events.Context{EventType: events.TypeRef{ID: event.Ref().ID, Generation: tc.generation}}
				var generations map[events.Generation]json.RawMessage
				if tc.alternate {
					generations = map[events.Generation]json.RawMessage{1: json.RawMessage(`{"Value":"alternate-released"}`)}
				}
				actualContext, value, err := observerruntime.DecodeContent(event.Descriptor(), events.Appended{Context: ec, Content: json.RawMessage(`{"Value":"released"}`), GenerationalContent: generations})
				if err != nil || actualContext.EventType.Generation != tc.wantGeneration {
					t.Fatalf("context = %#v, error = %v", actualContext, err)
				}
				if decoded, ok := value.(*GenerationContent); !ok || decoded.Value != tc.want {
					t.Fatalf("content = %#v", value)
				}
			})
		}
	}
}
