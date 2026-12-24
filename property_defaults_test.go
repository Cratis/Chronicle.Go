// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle_test

import (
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/compliance"
	"github.com/cratis/chronicle.go/contracts/eventtypes"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/kernelcapability"
	"github.com/cratis/chronicle.go/serialization"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

type quoteStatus int32
type quoteAmount float64
type quoteTerms struct {
	PaymentDays int
	Currency    string `json:"class./~currency"`
}
type quoteIssued struct {
	Terms        *quoteTerms
	BillingTerms *quoteTerms
	Amount       quoteAmount
	At           time.Time
	QuoteID      uuid.UUID
	Labels       []string
	Factors      map[string]int
	Currency     string
}
type quoteTermsPreviously struct{ PaymentDays int }
type quoteIssuedPreviously struct {
	BillingTerms *quoteTermsPreviously
	Currency     string
}
type quoteStatusChanged struct{ Status quoteStatus }

func TestEventPropertyDefaultsRequireGenerationValidation(t *testing.T) {
	const value = "default-must-not-appear-in-errors"
	registry := chronicle.NewRegistry()
	current, err := chronicle.RegisterEvent[quoteIssued](registry, events.WithID("quote-issued"), events.WithGeneration(2))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := chronicle.RegisterEventGeneration[quoteIssuedPreviously](registry, current, 1, events.WithPropertyDefault("Currency", value)); err != nil {
		t.Fatal(err)
	}
	requests := make(chan struct{}, 1)
	client, _ := testClient(t, &fakeKernel{register: func(*eventtypes.RegisterEventTypesRequest) { requests <- struct{}{} }}, chronicle.WithRegistry(registry))
	_, err = client.EventStore(testContext(t), "property-defaults")
	if !errors.Is(err, chronicle.ErrInvalidConfiguration) || !strings.Contains(err.Error(), "quote-issued") || strings.Contains(err.Error(), value) {
		t.Errorf("expected an identifying configuration error with no default value, got %v", err)
	}
	select {
	case <-requests:
		t.Fatal("event type registration RPC reached the kernel with validation disabled")
	default:
	}
}

// A kernel that ignores declared defaults would store the addition without them,
// and a later upgrade would not repair it; registration refuses before any RPC.
func TestEventPropertyDefaultsRequireASupportingKernel(t *testing.T) {
	for _, tc := range []struct {
		name, version string
		declared      bool
		admitted      bool
	}{
		{"declared on 19.268.1", "19.268.1", true, false},
		{"declared on unknown", "test-kernel", true, false},
		{"declared on 19.269.0", "19.269.0", true, true},
		{"none declared on 19.268.1", "19.268.1", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var options []events.TypeOption
			if tc.declared {
				options = append(options, events.WithPropertyDefault("Currency", "NOK"))
			}
			registry := chronicle.NewRegistry()
			if _, err := chronicle.RegisterEvent[quoteIssued](registry, options...); err != nil {
				t.Fatal(err)
			}
			var registrations atomic.Int32
			client, _ := testClient(t, &fakeKernel{version: tc.version, register: func(*eventtypes.RegisterEventTypesRequest) { registrations.Add(1) }},
				chronicle.WithRegistry(registry), chronicle.WithEventTypeGenerationValidation(true))
			_, err := client.EventStore(testContext(t), "property-defaults")
			if tc.admitted {
				if err != nil || registrations.Load() == 0 {
					t.Fatalf("registration: %v, %d requests", err, registrations.Load())
				}
				return
			}
			if !errors.Is(err, chronicle.ErrUnsupported) || !strings.Contains(err.Error(), "event property defaults requires Chronicle 19.269.0 or later") {
				t.Fatalf("defaults registered on %s: %v", tc.version, err)
			}
			if registrations.Load() != 0 {
				t.Fatal("refused registration reached the kernel")
			}
		})
	}
}

func TestDeclaredEventPropertyDefaultsOnTheWire(t *testing.T) {
	codecs, err := serialization.NewCodecs(serialization.Enum(serialization.EnumMember[quoteStatus]{Name: "Issued", Value: 2}))
	if err != nil {
		t.Fatal(err)
	}
	value := quoteIssued{
		Terms:        &quoteTerms{PaymentDays: 30, Currency: "NOK"},
		BillingTerms: &quoteTerms{PaymentDays: 45, Currency: "SEK"}, Amount: 12.5,
		At: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), QuoteID: uuid.MustParse("8d3c2284-c6f7-4225-a2bf-e738e2afba98"),
		Labels: []string{"new", "online"}, Factors: map[string]int{"z": 2, "a": 1}, Currency: "NOK",
	}
	cases := []struct {
		property, pointer, want string
		value                   any
	}{
		{"Terms", "/properties/terms", `{"paymentDays":30,"class./~currency":"NOK"}`, value.Terms},
		{"BillingTerms.Currency", "/properties/billingTerms/properties/class.~1~0currency", `"SEK"`, value.BillingTerms.Currency},
		{"Amount", "/properties/amount", `12.5`, value.Amount},
		{"At", "/properties/at", `"2026-01-02T03:04:05Z"`, value.At},
		{"QuoteID", "/properties/quoteID", `"8d3c2284-c6f7-4225-a2bf-e738e2afba98"`, value.QuoteID},
		{"Labels", "/properties/labels", `["new","online"]`, value.Labels},
		{"Factors", "/properties/factors", `{"a":1,"z":2}`, value.Factors},
		{"Currency", "/properties/currency", `"NOK"`, value.Currency},
	}
	register := func(withDefaults bool) *eventtypes.RegisterEventTypesRequest {
		t.Helper()
		registry := chronicle.NewRegistry()
		options := []events.TypeOption{events.WithGeneration(2)}
		// Declared enum profiles cannot be used in migrations.
		statusOptions := []events.TypeOption{events.WithCodecs(codecs)}
		var previous []events.TypeOption
		terms := *value.Terms
		if withDefaults {
			for _, c := range cases {
				input := c.value
				if c.property == "Terms" {
					input = &terms
				}
				options = append(options, events.WithPropertyDefault(c.property, input))
			}
			previous = append(previous, events.WithPropertyDefault("Currency", "SEK"))
			statusOptions = append(statusOptions, events.WithPropertyDefault("Status", quoteStatus(2)))
		}
		current, err := chronicle.RegisterEvent[quoteIssued](registry, options...)
		if err != nil {
			t.Fatal(err)
		}
		terms.Currency = "changed after declaration"
		prior, err := chronicle.RegisterEventGeneration[quoteIssuedPreviously](registry, current, 1, previous...)
		if err != nil {
			t.Fatal(err)
		}
		if err := chronicle.RegisterEventMigration(registry, current, prior, events.Migration[quoteIssued, quoteIssuedPreviously]{
			Upcast:   func(*events.MigrationBuilder[quoteIssued, quoteIssuedPreviously]) {},
			Downcast: func(*events.MigrationBuilder[quoteIssuedPreviously, quoteIssued]) {},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := chronicle.RegisterEvent[quoteStatusChanged](registry, statusOptions...); err != nil {
			t.Fatal(err)
		}
		requests := make(chan *eventtypes.RegisterEventTypesRequest, 1)
		client, _ := testClient(t, &fakeKernel{version: kernelcapability.EventPropertyDefaultsVersion, register: func(request *eventtypes.RegisterEventTypesRequest) { requests <- request }},
			chronicle.WithRegistry(registry), chronicle.WithNamingPolicy(serialization.CamelCase), chronicle.WithEventTypeGenerationValidation(true))
		ctx := testContext(t)
		if _, err := client.EventStore(ctx, "property-defaults"); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-requests:
			return got
		case <-ctx.Done():
			t.Fatal("no registration captured", ctx.Err())
			return nil
		}
	}
	first, second, plain := register(true), register(true), register(false)
	wire := first.Types[0]
	if !proto.Equal(first, second) {
		t.Fatal("registration changed across independently started clients")
	}
	if got := wire.Generations[0]; got.Generation != 1 || !maps.Equal(got.PropertyDefaults, map[string]string{"/properties/currency": `"SEK"`}) {
		t.Fatalf("historical generation defaults: %v", got.PropertyDefaults)
	}
	current := wire.Generations[1]
	if current.Generation != 2 || len(current.PropertyDefaults) != len(cases) {
		t.Fatalf("current generation defaults: %v", current.PropertyDefaults)
	}
	for _, c := range cases {
		t.Run(c.property, func(t *testing.T) {
			got := current.PropertyDefaults[c.pointer]
			if c.property == "Terms" { // Member order is not a wire requirement for an object default.
				var actual, want map[string]any
				if json.Unmarshal([]byte(got), &actual) != nil || json.Unmarshal([]byte(c.want), &want) != nil || !maps.Equal(actual, want) {
					t.Fatalf("%s: got %s, want %s", c.pointer, got, c.want)
				}
			} else if got != c.want {
				t.Fatalf("%s: got %s, want %s", c.pointer, got, c.want)
			}
		})
	}
	if got := first.Types[1].Generations[0].PropertyDefaults; !maps.Equal(got, map[string]string{"/properties/status": `2`}) {
		t.Fatalf("enum defaults: %v", got)
	}
	if plain.GetDisableValidation() {
		t.Fatal("expected generation validation enabled without property default options")
	}
	for _, registration := range plain.Types {
		for _, generation := range registration.Generations {
			if len(generation.GetPropertyDefaults()) != 0 {
				t.Fatalf("event %s generation %d sent undeclared defaults", registration.GetType().GetId(), generation.GetGeneration())
			}
		}
	}
	for _, registration := range first.Types {
		for _, generation := range registration.Generations {
			generation.PropertyDefaults = nil
		}
	}
	if !proto.Equal(first, plain) {
		t.Fatal("registration changed beyond the declared generation defaults")
	}
}

type protectedQuoteDetails struct {
	PrivateNote string `chronicle:"pii"`
	PublicNote  string
}
type quoteAccepted struct {
	Details  protectedQuoteDetails
	Private  quoteTerms `chronicle:"pii"`
	Notes    []protectedQuoteDetails
	Currency string
	Label    *string
	Secret   string
}

func TestInvalidEventPropertyDefaultsFailRegistrationWithoutValues(t *testing.T) {
	const value = "sensitive-value-must-not-appear"
	for _, c := range []struct {
		name, property string
		value          any
		extra          []events.TypeOption
	}{
		{name: "unknown", property: "Missing", value: value},
		{name: "collection child", property: "Notes.PublicNote", value: value},
		{name: "wrong type", property: "Details", value: value},
		{name: "null", property: "Label"},
		{name: "typed null", property: "Label", value: (*string)(nil)},
		{name: "duplicate", property: "Currency", value: value, extra: []events.TypeOption{events.WithPropertyDefault("Currency", "NOK")}},
		{name: "personal", property: "Details.PrivateNote", value: value},
		{name: "protected ancestor", property: "Private.Currency", value: value},
		{name: "protected descendant", property: "Details", value: protectedQuoteDetails{PrivateNote: value}},
		{name: "protected collection descendant", property: "Notes", value: []protectedQuoteDetails{{PrivateNote: value}}},
		{name: "encrypted", property: "Secret", value: value, extra: []events.TypeOption{events.WithProtection(compliance.Property("Secret", compliance.Classification{Encrypted: true, Scope: compliance.Namespace}))}},
	} {
		t.Run(c.name, func(t *testing.T) {
			registry := chronicle.NewRegistry()
			options := append(c.extra, events.WithID("quote-accepted"), events.WithPropertyDefault(c.property, c.value))
			_, err := chronicle.RegisterEvent[quoteAccepted](registry, options...)
			if !errors.Is(err, chronicle.ErrInvalidConfiguration) || !strings.Contains(err.Error(), "quote-accepted") || !strings.Contains(err.Error(), c.property) || strings.Contains(err.Error(), value) {
				t.Fatalf("expected an identifying registration error with no default value, got %v", err)
			}
		})
	}
	if _, err := chronicle.RegisterEvent[quoteAccepted](chronicle.NewRegistry(), events.WithPropertyDefault("Details.PublicNote", "visible")); err != nil {
		t.Fatalf("an unprotected sibling can have a default: %v", err)
	}
}
