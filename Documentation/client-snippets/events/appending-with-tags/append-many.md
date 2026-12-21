```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type EvTmMoneyWithdrawn struct {
    Amount float64 `json:"amount"`
}

type EvTmMoneyDeposited struct {
    Amount float64 `json:"amount"`
}

func transferTagged(ctx context.Context, store *chronicle.EventStore, fromAccount, toAccount events.SourceID, amount float64) error {
    result, err := store.EventLog().AppendBatch(ctx, []eventsequences.Entry{
        {Source: fromAccount, Event: EvTmMoneyWithdrawn{Amount: amount}, Tags: []events.Tag{"transfer"}},
        {Source: toAccount, Event: EvTmMoneyDeposited{Amount: amount}, Tags: []events.Tag{"transfer"}},
    })
    if err != nil {
        return err
    }
    return result.Err()
}
```
