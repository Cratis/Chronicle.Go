```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type GettingEventsOrderPlaced struct {
    OrderID string  `json:"orderId"`
    Total   float64 `json:"total"`
}

type GettingEventsOrderCancelled struct {
    OrderID string `json:"orderId"`
    Reason  string `json:"reason"`
}

func getOrderEvents(ctx context.Context, store *chronicle.EventStore, orderID events.SourceID, placed events.Type[GettingEventsOrderPlaced], cancelled events.Type[GettingEventsOrderCancelled]) ([]events.Appended, error) {
    // Filters the timeline to only the order events you care about.
    return store.EventLog().ReadSource(ctx, orderID, eventsequences.SourceFilter{EventTypes: []events.TypeRef{placed.Ref(), cancelled.Ref()}})
}
```
