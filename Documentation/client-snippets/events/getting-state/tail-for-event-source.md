```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type GettingStateInventoryAdjusted struct {
    Sku   string `json:"sku"`
    Delta int32  `json:"delta"`
}

type GettingStateInventoryReserved struct {
    Sku      string `json:"sku"`
    Quantity int32  `json:"quantity"`
}

func captureFor(ctx context.Context, store *chronicle.EventStore, inventoryID events.SourceID, adjusted events.Type[GettingStateInventoryAdjusted], reserved events.Type[GettingStateInventoryReserved]) (events.SequenceNumber, bool, error) {
    // Scopes the tail to a specific stream of inventory events.
    return store.EventLog().Tail(ctx, eventsequences.TailFilter{
        SourceID:   &inventoryID,
        EventTypes: []events.TypeRef{adjusted.Ref(), reserved.Ref()},
    })
}
```
