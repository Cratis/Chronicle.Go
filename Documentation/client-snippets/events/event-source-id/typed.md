```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type EventSourceIdOrderPlaced struct {
    CustomerID string  `json:"customerId"`
    Total      float64 `json:"total"`
}

// A domain-typed identifier: convert it to events.SourceID where the append needs one.
type CustomerID string

func placeOrderForCustomer(ctx context.Context, store *chronicle.EventStore, customerID CustomerID, total float64) error {
    _, err := store.EventLog().Append(ctx, events.SourceID(customerID), EventSourceIdOrderPlaced{CustomerID: string(customerID), Total: total})
    return err
}
```
