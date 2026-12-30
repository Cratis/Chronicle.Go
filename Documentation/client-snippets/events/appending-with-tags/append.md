```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type EvTgOrderPlaced struct {
    CustomerID string  `json:"customerId"`
    Total      float64 `json:"total"`
}

func placeTaggedOrder(ctx context.Context, store *chronicle.EventStore, orderID events.SourceID, customerID string, total float64) error {
    _, err := store.EventLog().AppendWithMetadata(ctx, orderID, EvTgOrderPlaced{CustomerID: customerID, Total: total},
        eventsequences.WithTags("checkout", "priority"))
    return err
}
```
