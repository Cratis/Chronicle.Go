```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
    "github.com/google/uuid"
)

type FlOrderPlaced struct {
    CustomerID  string  `json:"customerId"`
    TotalAmount float64 `json:"totalAmount"`
}

func appendOrders(ctx context.Context, store *chronicle.EventStore, customerID string) error {
    log := store.EventLog()

    // Appends to all observers: no extra metadata.
    if _, err := log.Append(ctx, events.SourceID(uuid.NewString()), FlOrderPlaced{CustomerID: customerID, TotalAmount: 42}); err != nil {
        return err
    }

    // Appends to all observers; additionally dispatched to observers filtering on the "premium" tag.
    if _, err := log.AppendWithMetadata(ctx, events.SourceID(uuid.NewString()), FlOrderPlaced{CustomerID: customerID, TotalAmount: 299},
        eventsequences.WithTags("premium")); err != nil {
        return err
    }

    // Appends with a stream type; dispatched to observers filtering on the "wholesale" stream type.
    _, err := log.AppendWithMetadata(ctx, events.SourceID(uuid.NewString()), FlOrderPlaced{CustomerID: customerID, TotalAmount: 1500},
        eventsequences.WithRoute(eventsequences.Route{StreamType: "wholesale"}))
    return err
}
```
