```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type SubscriptionsExplicitStartupShipmentDispatched struct {
    OrderID string `json:"orderId"`
}

func registerSubscriptionsAtStartup(ctx context.Context, client *chronicle.Client, shipmentDispatched events.Type[SubscriptionsExplicitStartupShipmentDispatched]) error {
    store, err := client.EventStore(ctx, "Quickstart")
    if err != nil {
        return err
    }
    // Safe to call on every application startup.
    return store.Subscriptions().Subscribe(ctx, "orders-from-fulfillment", "fulfillment-service", shipmentDispatched.Ref().ID)
}
```
