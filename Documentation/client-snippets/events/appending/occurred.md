```go
import (
    "time"
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type EvApOccOrderPlaced struct {
    CustomerID string  `json:"customerId"`
    Total      float64 `json:"total"`
}

func appendWithOccurred(ctx context.Context, store *chronicle.EventStore, eventSourceID events.SourceID, customerID string, total float64) error {
    _, err := store.EventLog().AppendWithMetadata(ctx, eventSourceID, EvApOccOrderPlaced{CustomerID: customerID, Total: total},
        eventsequences.WithOccurred(time.Date(2024, 1, 15, 10, 30, 0, 0, time.UTC)))
    return err
}
```
