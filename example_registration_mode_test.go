// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle_test

import (
	"context"

	chronicle "github.com/cratis/chronicle.go"
)

// An application registers everything for its own store and only the event
// types for a store owned by another application.
func ExampleWithRegistrationMode() {
	open := func(ctx context.Context, registry *chronicle.Registry) error {
		client, err := chronicle.NewClient(
			chronicle.WithRegistry(registry),
			chronicle.WithRegistrationMode(chronicle.RegistrationInline),
		)
		if err != nil {
			return err
		}
		defer func() { _ = client.Close() }()
		if _, err = client.EventStore(ctx, "orders"); err != nil {
			return err
		}
		// Sends the whole local event type catalog to "shipping"; its owner
		// must agree to that.
		_, err = client.EventStore(ctx, "shipping",
			chronicle.WithStoreRegistrationMode(chronicle.RegistrationEventTypesOnly))
		return err
	}
	_ = open
}
