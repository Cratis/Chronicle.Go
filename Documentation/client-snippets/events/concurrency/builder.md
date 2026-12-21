```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type EvCc3MoneyDeposited struct {
    Amount float64 `json:"amount"`
}

type EvCc3MoneyWithdrawn struct {
    Amount float64 `json:"amount"`
}

func processTransaction(ctx context.Context, store *chronicle.EventStore, accountID events.SourceID, deposited events.Type[EvCc3MoneyDeposited], withdrawn events.Type[EvCc3MoneyWithdrawn], amount float64) error {
    streamType := events.StreamType("Transactions")
    scope := eventsequences.Scope{
        Expectation: eventsequences.Exact(15),
        Filter: eventsequences.ScopeFilter{
            SourceID:   &accountID,
            StreamType: &streamType,
            EventTypes: []events.TypeRef{deposited.Ref(), withdrawn.Ref()},
        },
    }
    _, err := store.EventLog().AppendWithMetadata(ctx, accountID, EvCc3MoneyDeposited{Amount: amount},
        eventsequences.WithScope(scope),
        eventsequences.WithRoute(eventsequences.Route{StreamType: streamType}))
    return err
}
```
