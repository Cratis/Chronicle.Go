```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type SubscriptionsExplicitTypicalShipmentDispatched struct {
    OrderID string `json:"orderId"`
}

type SubscriptionsExplicitTypicalStockAdjusted struct {
    ItemID string `json:"itemId"`
    Delta  int32  `json:"delta"`
}

func registerSubscriptions(ctx context.Context, store *chronicle.EventStore, shipmentDispatched events.Type[SubscriptionsExplicitTypicalShipmentDispatched], stockAdjusted events.Type[SubscriptionsExplicitTypicalStockAdjusted]) error {
    if err := store.Subscriptions().Subscribe(ctx, "orders-from-fulfillment", "fulfillment-service", shipmentDispatched.Ref().ID); err != nil {
        return err
    }
    return store.Subscriptions().Subscribe(ctx, "inventory-updates", "warehouse-service", stockAdjusted.Ref().ID)
}
```
