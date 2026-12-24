```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
    "errors"
)

type FreshOrderPlaced struct {
    CustomerID string `json:"customerId"`
}

type FreshOrderLineAdded struct {
    Sku      string `json:"sku"`
    Quantity int32  `json:"quantity"`
}

type OrderLine struct {
    Sku      string
    Quantity int32
}

const maxAttempts = 3

// newOrderID mints a generated identifier, for example a TypeID such as order_01h455vb4pex5vsknk084sn02q.
func placeOrder(ctx context.Context, store *chronicle.EventStore, customerID string, lines []OrderLine, newOrderID func() events.SourceID) (events.SourceID, error) {
    for attempt := 0; attempt < maxAttempts; attempt++ {
        orderID := newOrderID()
        scope := eventsequences.Scope{
            // The order must not exist yet: a collision on the generated identifier is refused.
            Expectation: eventsequences.NoMatchingEvent(),
            Filter:      eventsequences.ScopeFilter{SourceID: &orderID},
        }
        entries := []eventsequences.Entry{{Source: orderID, Event: FreshOrderPlaced{CustomerID: customerID}}}
        for _, line := range lines {
            entries = append(entries, eventsequences.Entry{Source: orderID, Event: FreshOrderLineAdded{Sku: line.Sku, Quantity: line.Quantity}})
        }
        result, err := store.EventLog().AppendBatch(ctx, entries, eventsequences.WithScopes(eventsequences.LabeledScope{Label: "order", Scope: scope}))
        if err != nil {
            return "", err
        }
        if len(result.ConcurrencyViolations) == 0 {
            return orderID, result.Err()
        }
        // The identifier was taken: mint another and try again.
    }
    return "", errors.New("could not mint an unused order identifier")
}
```
