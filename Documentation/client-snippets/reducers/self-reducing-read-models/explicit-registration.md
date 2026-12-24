```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type ExplicitBalanceAdded struct {
    Amount float64 `json:"amount"`
}

type ExplicitAccountBalance struct {
    ID      string  `json:"id" chronicle:"key"`
    Balance float64 `json:"balance"`
}

func (ExplicitAccountBalance) Added(event ExplicitBalanceAdded, current *ExplicitAccountBalance, ec events.Context) *ExplicitAccountBalance {
    next := ExplicitAccountBalance{ID: string(ec.SourceID)}
    if current != nil {
        next = *current
    }
    next.Balance += event.Amount
    return &next
}

func registerExplicitAccountBalance(registry *chronicle.Registry) (readmodels.Model[ExplicitAccountBalance], error) {
    if _, err := chronicle.RegisterEvent[ExplicitBalanceAdded](registry, events.WithID("explicit-balance-added")); err != nil {
        return readmodels.Model[ExplicitAccountBalance]{}, err
    }
    model, err := chronicle.RegisterReadModel[ExplicitAccountBalance](registry)
    if err != nil {
        return model, err
    }
    // The reducer is registered by naming its type, the model it folds and its identity.
    return model, chronicle.RegisterReducer[ExplicitAccountBalance](registry, model, func() ExplicitAccountBalance { return ExplicitAccountBalance{} },
        reducers.WithID("account-balances"))
}
```
