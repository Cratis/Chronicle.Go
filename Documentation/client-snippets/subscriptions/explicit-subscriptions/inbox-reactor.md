```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type SubscriptionsExplicitOrderPlaced struct {
    OrderID string  `json:"orderId"`
    Amount  float64 `json:"amount"`
}

type SubscriptionsExplicitIncomingOrdersReactor struct{}

// A reactor observing events from another store reads them from its inbox.
func (*SubscriptionsExplicitIncomingOrdersReactor) OrderPlaced(event SubscriptionsExplicitOrderPlaced) {}

func registerSubscriptionsExplicitIncomingOrders(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[SubscriptionsExplicitOrderPlaced](registry, events.WithID("subscriptions-explicit-order-placed"), events.WithSourceStore("fulfillment-service")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*SubscriptionsExplicitIncomingOrdersReactor](registry, func() *SubscriptionsExplicitIncomingOrdersReactor { return &SubscriptionsExplicitIncomingOrdersReactor{} })
}
```
