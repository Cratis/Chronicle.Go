```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type SubscriptionsExplicitStockAdjusted struct {
    ItemID string `json:"itemId"`
    Delta  int32  `json:"delta"`
}

type SubscriptionsExplicitStockReserved struct {
    ItemID   string `json:"itemId"`
    Quantity int32  `json:"quantity"`
}

func subscribeToInventory(ctx context.Context, store *chronicle.EventStore, adjusted events.Type[SubscriptionsExplicitStockAdjusted], reserved events.Type[SubscriptionsExplicitStockReserved]) error {
    return store.Subscriptions().Subscribe(ctx, "inventory-updates", "warehouse-service", adjusted.Ref().ID, reserved.Ref().ID)
}
```
