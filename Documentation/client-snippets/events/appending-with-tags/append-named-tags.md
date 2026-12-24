```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type EvNaOrderPlaced struct {
    Total float64 `json:"total"`
}

func placeOrderWithNamedTags(ctx context.Context, store *chronicle.EventStore, orderID events.SourceID, checkoutSessionID string, total float64) error {
    _, err := store.EventLog().AppendWithMetadata(ctx, orderID, EvNaOrderPlaced{Total: total},
        eventsequences.WithNamedTags(
            events.NamedTag{Name: "checkout-session", Value: checkoutSessionID},
            events.NamedTag{Name: "sales-channel", Value: "web"}),
        eventsequences.WithTags("checkout"))
    return err
}
```
