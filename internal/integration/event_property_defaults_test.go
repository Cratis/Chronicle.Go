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
	"github.com/cratis/chronicle.go/contracts/host"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/kernelcapability"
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

func TestKernelInPlaceEventPropertyDefaults(t *testing.T) {
	t.Run("required text", func(t *testing.T) {
		verifyPurchasePropertyDefault[purchaseRecordedWithCurrency](newKernelFixture(t), "Currency", "NOK")
	})
	t.Run("exact binary fraction", func(t *testing.T) {
		verifyPurchasePropertyDefault[purchaseRecordedWithAmount](newKernelFixture(t), "Amount", 12.5)
	})
	t.Run("inexact binary fraction", func(t *testing.T) {
		f := newKernelFixture(t)
		requireRecordedFractionDefaults(f)
		verifyPurchasePropertyDefault[purchaseRecordedWithAmount](f, "Amount", 0.1)
	})
}

func verifyPurchasePropertyDefault[T any, V comparable](f *kernelFixture, property string, value V) {
	f.t.Helper()
	const id = "purchase-recorded"
	const source = "purchase"
	const number = "purchase-123"
	validation := chronicle.WithEventTypeGenerationValidation(true)
	before := f.client(integrationRegistry[purchaseRecorded](f.t, events.WithID(id)), validation)
	store, err := before.EventStore(f.ctx, f.storeName)
	requirePropertyDefaultRegistration(f.t, "initial registration", err)
	appendSuccessfully(f.t, f.ctx, store, source, purchaseRecorded{Number: number})
	for _, stage := range []string{"initial evolution", "repeat registration"} {
		registry := integrationRegistry[T](f.t, events.WithID(id), events.WithPropertyDefault(property, value))
		client := f.client(registry, validation)
		_, err := client.EventStore(f.ctx, f.storeName)
		requirePropertyDefaultRegistration(f.t, stage, err)
	}
	history := f.read(source)
	if len(history) != 1 || history[0].GetContext().GetEventType().GetGeneration() != 1 {
		f.t.Fatalf("expected one historical event still in generation 1, got %v", history)
	}
	var content map[string]json.RawMessage
	if err := json.Unmarshal([]byte(history[0].Content), &content); err != nil {
		f.t.Fatal(err)
	}
	var got V
	if err := json.Unmarshal(content[property], &got); err != nil || got != value || string(content["Number"]) != `"`+number+`"` {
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
	// Before a release exists, only the known fixed build positively identifies the fix.
	const fixedCommit = "0a380e0811c0058ade746677f8264d70bfc29f3e"
	const minimum = "<KERNEL_WITH_7075>"
	have, known := kernelcapability.ParseRelease(version.GetVersion())
	want, released := kernelcapability.ParseRelease(minimum)
	if version.GetCommitSha() == fixedCommit || known && released && releaseAtLeast(have, want) {
		return
	}
	f.t.Skipf("kernel %s does not have a known fix for Chronicle#7075", version.GetVersion())
}

func releaseAtLeast(have, want kernelcapability.Release) bool {
	return cmp.Or(cmp.Compare(have.Major, want.Major), cmp.Compare(have.Minor, want.Minor), cmp.Compare(have.Patch, want.Patch)) > 0 ||
		have.Core == want.Core && !have.Prerelease
}
