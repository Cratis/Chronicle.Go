```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/eventsequences"
    "errors"
    "github.com/cratis/chronicle.go/transactions"
)

type MlMoneyWithdrawn struct {
    Amount float64 `json:"amount"`
}

type MlMonthlyWithdrawals struct {
    ID        string  `json:"id" chronicle:"key"`
    Withdrawn float64 `json:"withdrawn" chronicle:"add(MlMoneyWithdrawn,from=amount)"`
}

// Withdraw refuses once the month's limit is reached, and protects that decision with a decision read.
func withdraw(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[MlMonthlyWithdrawals], account events.SourceID, amount float64) (limitReached bool, err error) {
    unit, owner, err := transactions.Begin(ctx, store.EventLog())
    if err != nil {
        return false, err
    }
    defer func() { err = errors.Join(err, owner.Rollback()) }()

    read, err := readmodels.DecisionsFor(store.ReadModels(), model).GetDetached(ctx, readmodels.Key(account))
    if err != nil {
        return false, err
    }
    if err := unit.Enroll(read.Token); err != nil {
        return false, err
    }
    if read.Instance.Value.Withdrawn+amount > 10_000 {
        return true, nil
    }
    if err := unit.Stage(ctx, []eventsequences.Entry{{
        Source: account,
        Event:  MlMoneyWithdrawn{Amount: amount},
        Route:  eventsequences.Route{StreamType: "Transactions", StreamID: "2026-10"},
    }}); err != nil {
        return false, err
    }
    result, err := owner.Commit(ctx)
    if err != nil {
        return false, err
    }
    return false, result.Err()
}
```
