// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package events_test

import (
	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/events"
)

func ExampleWithPropertyDefault() {
	type PurchaseRecorded struct {
		Number   string
		Currency string // Added in place to generation 1.
	}
	registry := chronicle.NewRegistry()
	_, err := chronicle.RegisterEvent[PurchaseRecorded](registry,
		events.WithID("purchase-recorded"),
		events.WithPropertyDefault("Currency", "NOK"))
	if err != nil {
		panic(err)
	}
}
