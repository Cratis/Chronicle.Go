```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type EvNtMoneyWithdrawn struct {
    Amount float64 `json:"amount"`
}

type EvNtMoneyDeposited struct {
    Amount float64 `json:"amount"`
}

func transferWithNamedTags(ctx context.Context, store *chronicle.EventStore, fromAccount, toAccount events.SourceID, amount float64) error {
    result, err := store.EventLog().AppendBatch(ctx, []eventsequences.Entry{
        {Source: fromAccount, Event: EvNtMoneyWithdrawn{Amount: amount}, NamedTags: []events.NamedTag{{Name: "ledger-side", Value: "debit"}}},
        {Source: toAccount, Event: EvNtMoneyDeposited{Amount: amount}, NamedTags: []events.NamedTag{{Name: "ledger-side", Value: "credit"}}},
    })
    if err != nil {
        return err
    }
    return result.Err()
}
```
