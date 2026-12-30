```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type SubscriptionsOutboxInboxOrderPlaced struct {
    OrderID string `json:"orderId"`
}

type SubscriptionsOutboxInboxIncomingOrdersReactor struct{}

// Handles OrderPlaced events from any subscribed source event store.
func (*SubscriptionsOutboxInboxIncomingOrdersReactor) OrderPlaced(event SubscriptionsOutboxInboxOrderPlaced) {}

func registerSubscriptionsOutboxInboxReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[SubscriptionsOutboxInboxOrderPlaced](registry, events.WithID("subscriptions-outbox-inbox-order-placed"), events.WithSourceStore("ordering-service")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*SubscriptionsOutboxInboxIncomingOrdersReactor](registry, func() *SubscriptionsOutboxInboxIncomingOrdersReactor { return &SubscriptionsOutboxInboxIncomingOrdersReactor{} })
}
```
