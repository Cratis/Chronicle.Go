```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type SubscriptionsImplicitSepShipmentDispatched struct {
    OrderID string `json:"orderId"`
}

type SubscriptionsImplicitSepOrderPlaced struct {
    OrderID string `json:"orderId"`
}

type SubscriptionsImplicitFulfillmentReactor struct{}

func (*SubscriptionsImplicitFulfillmentReactor) ShipmentDispatched(event SubscriptionsImplicitSepShipmentDispatched) {}

type SubscriptionsImplicitOrderingReactor struct{}

func (*SubscriptionsImplicitOrderingReactor) OrderPlaced(event SubscriptionsImplicitSepOrderPlaced) {}

// A reactor may observe events from one source store only, so each store gets its own reactor.
func registerSeparateReactors(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[SubscriptionsImplicitSepShipmentDispatched](registry, events.WithID("subscriptions-implicit-sep-shipment-dispatched"), events.WithSourceStore("fulfillment-service")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[SubscriptionsImplicitSepOrderPlaced](registry, events.WithID("subscriptions-implicit-sep-order-placed"), events.WithSourceStore("ordering-service")); err != nil {
        return err
    }
    if err := chronicle.RegisterReactor[*SubscriptionsImplicitFulfillmentReactor](registry, func() *SubscriptionsImplicitFulfillmentReactor { return &SubscriptionsImplicitFulfillmentReactor{} }); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*SubscriptionsImplicitOrderingReactor](registry, func() *SubscriptionsImplicitOrderingReactor { return &SubscriptionsImplicitOrderingReactor{} })
}
```
