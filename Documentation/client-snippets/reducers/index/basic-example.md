```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type RiADepositMade struct {
    Amount float64 `json:"amount"`
}

type RiAWithdrawalMade struct {
    Amount float64 `json:"amount"`
}

type RiAAccountBalance struct {
    ID          string    `json:"id" chronicle:"key"`
    Balance     float64   `json:"balance"`
    LastUpdated time.Time `json:"lastUpdated"`
}

type riAAccountBalanceReducer struct{}

func (riAAccountBalanceReducer) DepositMade(event RiADepositMade, cur *RiAAccountBalance, ec events.Context) *RiAAccountBalance {
    next := RiAAccountBalance{ID: string(ec.SourceID)}
    if cur != nil {
        next = *cur
    }
    next.Balance += event.Amount
    next.LastUpdated = ec.Occurred
    return &next
}

func (riAAccountBalanceReducer) WithdrawalMade(event RiAWithdrawalMade, cur *RiAAccountBalance, ec events.Context) *RiAAccountBalance {
    next := RiAAccountBalance{ID: string(ec.SourceID)}
    if cur != nil {
        next = *cur
    }
    next.Balance -= event.Amount
    next.LastUpdated = ec.Occurred
    return &next
}

func registerRiAAccountBalance(registry *chronicle.Registry) (readmodels.Model[RiAAccountBalance], error) {
    if _, err := chronicle.RegisterEvent[RiADepositMade](registry, events.WithID("ri-a-deposit-made")); err != nil {
        return readmodels.Model[RiAAccountBalance]{}, err
    }
    if _, err := chronicle.RegisterEvent[RiAWithdrawalMade](registry, events.WithID("ri-a-withdrawal-made")); err != nil {
        return readmodels.Model[RiAAccountBalance]{}, err
    }
    model, err := chronicle.RegisterReadModel[RiAAccountBalance](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[riAAccountBalanceReducer](registry, model, func() riAAccountBalanceReducer { return riAAccountBalanceReducer{} })
}
```
