```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
    "fmt"
)

type EvCc7MoneyWithdrawnForTransfer struct {
    Amount float64 `json:"amount"`
}

type EvCc7MoneyDepositedForTransfer struct {
    Amount float64 `json:"amount"`
}

func transferMoney(ctx context.Context, store *chronicle.EventStore, fromAccount, toAccount events.SourceID, amount float64) error {
    result, err := store.EventLog().AppendBatch(ctx, []eventsequences.Entry{
        {Source: fromAccount, Event: EvCc7MoneyWithdrawnForTransfer{Amount: amount}},
        {Source: toAccount, Event: EvCc7MoneyDepositedForTransfer{Amount: amount}},
    }, eventsequences.WithScopes(
        eventsequences.LabeledScope{Label: "from", Scope: eventsequences.Scope{Expectation: eventsequences.Exact(100), Filter: eventsequences.ScopeFilter{SourceID: &fromAccount}}},
        eventsequences.LabeledScope{Label: "to", Scope: eventsequences.Scope{Expectation: eventsequences.Exact(200), Filter: eventsequences.ScopeFilter{SourceID: &toAccount}}},
    ))
    if err != nil {
        return err
    }
    for _, violation := range result.ConcurrencyViolations {
        fmt.Println("Concurrency violation for", violation.SourceID)
    }
    return result.Err()
}
```
