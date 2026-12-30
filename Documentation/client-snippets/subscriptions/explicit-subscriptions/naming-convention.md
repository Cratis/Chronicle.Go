```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type SubscriptionsExplicitNamingShipmentDispatched struct {
    OrderID string `json:"orderId"`
}

type SubscriptionsExplicitNamingStockAdjusted struct {
    ItemID string `json:"itemId"`
    Delta  int32  `json:"delta"`
}

func subscribeByConvention(ctx context.Context, store *chronicle.EventStore, shipmentDispatched events.Type[SubscriptionsExplicitNamingShipmentDispatched], stockAdjusted events.Type[SubscriptionsExplicitNamingStockAdjusted]) error {
    // subscription-id format: {target}-from-{source}
    if err := store.Subscriptions().Subscribe(ctx, "orders-from-fulfillment", "fulfillment-service", shipmentDispatched.Ref().ID); err != nil {
        return err
    }
    return store.Subscriptions().Subscribe(ctx, "inventory-from-warehouse", "warehouse-service", stockAdjusted.Ref().ID)
}
```
