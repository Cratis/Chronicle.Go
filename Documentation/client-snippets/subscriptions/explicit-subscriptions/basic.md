```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type SubscriptionsExplicitShipmentDispatched struct {
    OrderID string `json:"orderId"`
}

func subscribe(ctx context.Context, store *chronicle.EventStore, shipmentDispatched events.Type[SubscriptionsExplicitShipmentDispatched]) error {
    return store.Subscriptions().Subscribe(ctx, "orders-from-fulfillment", "fulfillment-service", shipmentDispatched.Ref().ID)
}
```
