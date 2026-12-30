```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type EvCc4PaymentProcessed struct {
    Amount float64 `json:"amount"`
}

type EvCc4PaymentFailed struct {
    Amount float64 `json:"amount"`
}

type EvCc4PaymentRefunded struct {
    Amount float64 `json:"amount"`
}

func processPayment(ctx context.Context, store *chronicle.EventStore, accountID events.SourceID, processed events.Type[EvCc4PaymentProcessed], failed events.Type[EvCc4PaymentFailed], refunded events.Type[EvCc4PaymentRefunded], amount float64) error {
    // Only check concurrency for payment-related events.
    scope := eventsequences.Scope{
        Expectation: eventsequences.Exact(20),
        Filter: eventsequences.ScopeFilter{
            SourceID:   &accountID,
            EventTypes: []events.TypeRef{processed.Ref(), failed.Ref(), refunded.Ref()},
        },
    }
    _, err := store.EventLog().AppendWithMetadata(ctx, accountID, EvCc4PaymentProcessed{Amount: amount}, eventsequences.WithScope(scope))
    return err
}
```
