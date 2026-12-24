```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type EvTrMoneyWithdrawn struct {
    Amount float64 `json:"amount"`
}

type EvTrMoneyDeposited struct {
    Amount float64 `json:"amount"`
}

func transfer(ctx context.Context, store *chronicle.EventStore, fromAccount, toAccount events.SourceID, amount float64) error {
    result, err := store.EventLog().AppendBatch(ctx, []eventsequences.Entry{
        {Source: fromAccount, Event: EvTrMoneyWithdrawn{Amount: amount}},
        {Source: toAccount, Event: EvTrMoneyDeposited{Amount: amount}},
    })
    if err != nil {
        return err
    }
    return result.Err()
}
```
