// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package registrations

import "context"

//chronicle:event
type OrderConfirmed struct{ Order string }

//chronicle:reactor id=confirm-orders
type ConfirmOrders struct{}

func NewConfirmOrders() *ConfirmOrders { return &ConfirmOrders{} }

func (*ConfirmOrders) Reserve(_ context.Context, e OrderPlaced) (OrderConfirmed, error) {
	return OrderConfirmed(e), nil
}

//chronicle:reactor
type AuditPayments struct{}

func NewAuditPayments() AuditPayments { return AuditPayments{} }

func (AuditPayments) Audit(context.Context, InvoicePaid) error { return nil }
