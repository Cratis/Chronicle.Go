// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package projections_test

import (
	"errors"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/projections"
	"github.com/google/uuid"
)

type guidProjectedModel struct {
	Lookup string
	Values map[uuid.UUID]string
}

type guidProjectedEvent struct{ Values map[uuid.UUID]string }

type guidDottedEvent struct {
	Labels map[uuid.UUID]string `json:"outer.labels"`
}

// The kernel reads a dot in a source name as a path into a nested object.
func TestGuidDictionaryProjectionRefusesDottedSourceName(t *testing.T) {
	builder := projections.NewBuilder("guid-dictionary", mustModel[guidProjectedModel](t), projections.NoAutoMap())
	projections.From(builder, mustEvent[guidDottedEvent](t), func(from *projections.FromBuilder[guidProjectedModel, guidDottedEvent]) {
		projections.Map(from,
			projections.Path[guidProjectedModel, map[uuid.UUID]string]("Values"),
			projections.Path[guidDottedEvent, map[uuid.UUID]string]("outer.labels"))
	})
	if _, err := builder.Build(); !errors.Is(err, chronicle.ErrUnsupported) {
		t.Fatalf("dotted source name: %v", err)
	}
}

func TestGuidDictionaryProjectionAdmission(t *testing.T) {
	model := mustModel[guidProjectedModel](t)
	event := mustEvent[guidProjectedEvent](t)
	for _, mode := range []string{"automap", "explicit", "join", "variant", "correlation key", "set once"} {
		t.Run(mode, func(t *testing.T) {
			var options []projections.Option
			switch mode {
			case "explicit":
				options = append(options, projections.NoAutoMap())
			case "variant":
				options = append(options, projections.VariantOf[interface{ Values() }]())
			}
			builder := projections.NewBuilder("guid-dictionary", model, options...)
			modelValues := projections.Path[guidProjectedModel, map[uuid.UUID]string]("Values")
			eventValues := projections.Path[guidProjectedEvent, map[uuid.UUID]string]("Values")
			switch mode {
			case "join":
				projections.Join(builder, event, projections.Path[guidProjectedModel, string]("Lookup"), nil)
			case "correlation key":
				projections.From(builder, event, nil, projections.UsingKey(eventValues))
			case "explicit":
				projections.From(builder, event, func(from *projections.FromBuilder[guidProjectedModel, guidProjectedEvent]) {
					projections.Map(from, modelValues, eventValues)
				})
			case "set once":
				projections.From(builder, event, func(from *projections.FromBuilder[guidProjectedModel, guidProjectedEvent]) {
					projections.MapOnce(from, modelValues, eventValues)
				})
			default:
				projections.From(builder, event, nil)
			}
			_, err := builder.Build()
			acceptable := errors.Is(err, chronicle.ErrUnsupported)
			if mode == "automap" || mode == "explicit" {
				acceptable = err == nil
			}
			if !acceptable {
				t.Fatalf("GUID dictionary projection error = %v", err)
			}
		})
	}
}

type guidControlKey struct {
	Item string `json:"item"`
}
type guidDirectKey struct {
	Item   string               `json:"item"`
	Labels map[uuid.UUID]string `json:"labels"`
}
type guidNestedKey struct {
	Item  string `json:"item"`
	Inner struct {
		Rows []map[string]map[uuid.UUID]string `json:"rows"`
	} `json:"inner"`
}

// guidIgnoredKey carries UUID maps the serializer never emits (ignored and
// unexported), so they cannot affect the identity.
type guidIgnoredKey struct {
	Item   string               `json:"item"`
	Hidden map[uuid.UUID]int    `json:"-"`
	hidden map[uuid.UUID]string //nolint:unused // serializer skips unexported fields
	Nested struct {
		Name    string                            `json:"name"`
		Skipped []map[string]map[uuid.UUID]string `json:"-"`
	} `json:"nested"`
}

func buildGuidCompositeKey[K any](t *testing.T, parent bool) error {
	t.Helper()
	define := func(b *projections.CompositeKeyBuilder[K, ItemAdded]) {
		projections.KeyPart(b, projections.Path[K, string]("item"), projections.Path[ItemAdded, string]("itemId"))
	}
	option := projections.UsingCompositeKey(define)
	if parent {
		option = projections.UsingCompositeParentKey(define)
	}
	builder := projections.NewBuilder("guid-key", mustModel[CompositeFluent](t))
	projections.From(builder, mustEvent[ItemAdded](t), nil, option)
	_, err := builder.Build()
	return err
}

// The event/document plan admits map[uuid.UUID]string, but a correlation
// identity must not carry one, in any serialized member.
func TestCompositeKeysRefuseUUIDDictionaries(t *testing.T) {
	for _, parent := range []bool{false, true} {
		if err := buildGuidCompositeKey[guidControlKey](t, parent); err != nil {
			t.Fatalf("control key (parent=%v): %v", parent, err)
		}
		if err := buildGuidCompositeKey[guidIgnoredKey](t, parent); err != nil {
			t.Fatalf("ignored/unexported UUID maps rejected (parent=%v): %v", parent, err)
		}
		if err := buildGuidCompositeKey[guidDirectKey](t, parent); err == nil {
			t.Fatalf("direct UUID dictionary admitted in key (parent=%v)", parent)
		}
		if err := buildGuidCompositeKey[guidNestedKey](t, parent); err == nil {
			t.Fatalf("nested UUID dictionary admitted in key (parent=%v)", parent)
		}
	}
}
