// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package registrations

//chronicle:event
type OrderPlaced struct{ Order string }

//chronicle:event-generation current=SubscriptionChanged generation=1 id=SubscriptionChanged
type LegacySubscription struct{ Customer string }

//chronicle:event generation=2
type SubscriptionChanged struct{ Customer, Plan string }

type (
	//chronicle:event id=payments.paid
	InvoicePaid struct{ Invoice string }
)
