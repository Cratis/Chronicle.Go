```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
    "github.com/google/uuid"
)

type FlGOrderPlaced struct {
    TotalAmount float64 `json:"totalAmount"`
}

func placeOrder(ctx context.Context, store *chronicle.EventStore, totalAmount float64) error {
    _, err := store.EventLog().AppendWithMetadata(ctx, events.SourceID(uuid.NewString()), FlGOrderPlaced{TotalAmount: totalAmount},
        eventsequences.WithTags("priority"),
        eventsequences.WithRoute(eventsequences.Route{SourceType: "order", StreamType: "fulfillment"}))
    return err
}
```
