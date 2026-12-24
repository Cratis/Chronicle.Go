//go:build integration

// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package integration_test

import (
	"cmp"
	"encoding/json"
	"errors"
	"testing"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/contracts/eventtypes"
	"github.com/cratis/chronicle.go/contracts/host"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/kernelcapability"
	"github.com/cratis/chronicle.go/internal/wire"
	"google.golang.org/protobuf/types/known/emptypb"
)

type purchaseRecorded struct{ Number string }
type purchaseRecordedWithCurrency struct {
	Number   string
	Currency string
}
type purchaseRecordedWithAmount struct {
	Number string
	Amount float64
}

const (
	purchaseEventID = "purchase-recorded"
	purchaseSource  = "purchase"
	purchaseNumber  = "purchase-123"
)

func TestKernelInPlaceEventPropertyDefaults(t *testing.T) {
	t.Run("required text", func(t *testing.T) {
		f := newKernelFixture(t)
		registerPurchasePropertyDefault[purchaseRecordedWithCurrency](f, "Currency", "NOK")
		omitted := f.client(integrationRegistry[purchaseRecordedWithCurrency](t, events.WithID(purchaseEventID)), chronicle.WithEventTypeGenerationValidation(true))
		_, err := omitted.EventStore(f.ctx, f.storeName)
		requirePropertyDefaultRegistration(t, "registration without a default proposal", err)
		verifyPurchaseHistory(f, "Currency", "NOK")
		requireRejectedPurchaseCurrencyDefault(f)
		verifyPurchaseHistory(f, "Currency", "NOK")
	})
	t.Run("exact binary fraction", func(t *testing.T) {
		f := newKernelFixture(t)
		registerPurchasePropertyDefault[purchaseRecordedWithAmount](f, "Amount", 12.5)
		verifyPurchaseHistory(f, "Amount", 12.5)
	})
	t.Run("inexact binary fraction", func(t *testing.T) {
		f := newKernelFixture(t)
		requireRecordedFractionDefaults(f)
		registerPurchasePropertyDefault[purchaseRecordedWithAmount](f, "Amount", 0.1)
		verifyPurchaseHistory(f, "Amount", 0.1)
	})
}

func registerPurchasePropertyDefault[T any](f *kernelFixture, property string, value any) {
	f.t.Helper()
	validation := chronicle.WithEventTypeGenerationValidation(true)
	before := f.client(integrationRegistry[purchaseRecorded](f.t, events.WithID(purchaseEventID)), validation)
	store, err := before.EventStore(f.ctx, f.storeName)
	requirePropertyDefaultRegistration(f.t, "initial registration", err)
	appendSuccessfully(f.t, f.ctx, store, purchaseSource, purchaseRecorded{Number: purchaseNumber})
	for _, stage := range []string{"initial evolution", "repeat registration"} {
		registry := integrationRegistry[T](f.t, events.WithID(purchaseEventID), events.WithPropertyDefault(property, value))
		client := f.client(registry, validation)
		_, err := client.EventStore(f.ctx, f.storeName)
		requirePropertyDefaultRegistration(f.t, stage, err)
	}
}

func requireRejectedPurchaseCurrencyDefault(f *kernelFixture) {
	f.t.Helper()
	registry := chronicle.NewRegistry()
	proposal, err := chronicle.RegisterEvent[purchaseRecordedWithCurrency](registry, events.WithID(purchaseEventID), events.WithPropertyDefault("Currency", "USD"))
	if err != nil {
		f.t.Fatal(err)
	}
	client := f.client(registry, chronicle.WithEventTypeGenerationValidation(true))
	_, err = client.EventStore(f.ctx, f.storeName)
	var registration *chronicle.RegistrationError
	var envelope *chronicle.EnvelopeError
	if !errors.As(err, &registration) || !errors.As(err, &envelope) || !envelope.Authorized || len(envelope.ValidationResults) != 0 || len(envelope.ExceptionMessages) != 1 {
		f.t.Fatalf("expected an authorized registration exception for USD, got %v", err)
	}

	// RegisterEventTypes only returns exception text. Diagnose the failed
	// proposal afterwards using the kernel's structured compatibility result.
	descriptor := proposal.Descriptor()
	generation := uint32(proposal.Ref().Generation)
	response, err := eventtypes.NewEventTypesClient(f.conn).CheckEventTypeRegistrations(f.ctx, &eventtypes.CheckEventTypeRegistrationsRequest{
		EventStore: string(f.storeName),
		Types: []*eventtypes.EventTypeRegistration{{
			Type: &eventtypes.EventType{Id: purchaseEventID, Generation: generation}, Schema: descriptor.Schema(),
			Generations: []*eventtypes.EventTypeGenerationDefinition{{Generation: generation, Schema: descriptor.Schema(), PropertyDefaults: descriptor.PropertyDefaults()}},
		}},
	})
	if err != nil {
		f.t.Fatal(err)
	}
	if err := wire.CheckEnvelope(response); err != nil {
		f.t.Fatal(err)
	}
	results := response.GetResponse().GetResults()
	if len(results) != 1 {
		f.t.Fatalf("expected one compatibility result for USD, got %d", len(results))
	}
	result := results[0]
	if result.GetAccepted() || result.GetEventType() != purchaseEventID || result.GetGeneration() != generation ||
		result.GetClassification() != "Breaking" || result.GetKeyword() != "default" || result.GetPath() != "$/properties/Currency" {
		f.t.Fatalf("expected a breaking Currency default conflict for USD, got %v", result)
	}
	// Correlate the exception with the structured verdict without pinning prose.
	if result.GetReason() == "" || envelope.ExceptionMessages[0] != result.GetReason() {
		f.t.Fatal("registration failed for a different reason than the diagnosed default conflict")
	}
}

func verifyPurchaseHistory[V comparable](f *kernelFixture, property string, value V) {
	f.t.Helper()
	history := f.read(purchaseSource)
	if len(history) != 1 || history[0].GetContext().GetEventType().GetGeneration() != 1 {
		f.t.Fatalf("expected one historical event still in generation 1, got %v", history)
	}
	var content map[string]json.RawMessage
	if err := json.Unmarshal([]byte(history[0].Content), &content); err != nil {
		f.t.Fatal(err)
	}
	var got V
	if err := json.Unmarshal(content[property], &got); err != nil || got != value || string(content["Number"]) != `"`+purchaseNumber+`"` {
		f.t.Fatalf("historical event did not keep its number and gain %s = %v: %s (%v)", property, value, history[0].Content, err)
	}
}

func requirePropertyDefaultRegistration(t *testing.T, stage string, err error) {
	t.Helper()
	if err == nil {
		return
	}
	var envelope *chronicle.EnvelopeError
	if errors.As(err, &envelope) {
		t.Logf("kernel exceptions: %v; validation: %v", envelope.ExceptionMessages, envelope.ValidationResults)
	}
	t.Fatalf("%s: %v", stage, err)
}

func requireRecordedFractionDefaults(f *kernelFixture) {
	f.t.Helper()
	version, err := host.NewServerClient(f.conn).GetVersionInfo(f.ctx, &emptypb.Empty{})
	if err != nil {
		f.t.Fatal(err)
	}
	const minimum = "19.270.0"
	want, valid := kernelcapability.ParseRelease(minimum)
	if !valid {
		f.t.Fatalf("invalid minimum kernel release %q", minimum)
	}
	have, known := kernelcapability.ParseRelease(version.GetVersion())
	if known && releaseAtLeast(have, want) {
		return
	}
	f.t.Skipf("kernel %s does not have a known fix for Chronicle#7075", version.GetVersion())
}

func releaseAtLeast(have, want kernelcapability.Release) bool {
	return cmp.Or(cmp.Compare(have.Major, want.Major), cmp.Compare(have.Minor, want.Minor), cmp.Compare(have.Patch, want.Patch)) > 0 ||
		have.Core == want.Core && !have.Prerelease
}
