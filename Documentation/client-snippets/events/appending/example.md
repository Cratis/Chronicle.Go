```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type EvApOrderPlaced struct {
    CustomerID string  `json:"customerId"`
    Total      float64 `json:"total"`
}

func placeOrder(ctx context.Context, store *chronicle.EventStore, orderID events.SourceID, customerID string, total float64) error {
    result, err := store.EventLog().Append(ctx, orderID, EvApOrderPlaced{CustomerID: customerID, Total: total})
    if err != nil {
        return err // An unknown outcome must not be retried blindly.
    }
    if err := result.Err(); err != nil {
        // Decide whether to retry or surface a conflict to the caller.
        return err
    }
    return nil
}
```
