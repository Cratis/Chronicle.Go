// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package registrations

import (
	"context"

	"github.com/cratis/chronicle.go/events"
)

//chronicle:readmodel id=orders.summary generation=2
type OrderSummary struct{ Order string }

//chronicle:reducer model=OrderSummary id=orders.reducer version=v1
type OrderReducer struct{}

func NewOrderReducer(context.Context) (*OrderReducer, error) { return &OrderReducer{}, nil }

func (*OrderReducer) Place(_ context.Context, e OrderPlaced, _ *OrderSummary, _ events.Context) (*OrderSummary, error) {
	return &OrderSummary{Order: e.Order}, nil
}

//chronicle:readmodel
type PaymentSummary struct{ Invoice string }

//chronicle:reducer model=PaymentSummary
type PaymentReducer struct{}

func NewPaymentReducer() PaymentReducer { return PaymentReducer{} }

func (PaymentReducer) Pay(_ context.Context, e InvoicePaid, _ *PaymentSummary, _ events.Context) (*PaymentSummary, error) {
	return &PaymentSummary{Invoice: e.Invoice}, nil
}
