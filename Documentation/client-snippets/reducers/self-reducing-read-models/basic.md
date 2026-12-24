```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type SelfBalanceAdded struct {
    Amount float64 `json:"amount"`
}

type SelfBalanceCleared struct{}

// SelfAccountBalance is both the read model and the reducer that folds it.
type SelfAccountBalance struct {
    ID      string  `json:"id" chronicle:"key"`
    Balance float64 `json:"balance"`
}

func (SelfAccountBalance) Added(event SelfBalanceAdded, current *SelfAccountBalance, ec events.Context) *SelfAccountBalance {
    next := SelfAccountBalance{ID: string(ec.SourceID)}
    if current != nil {
        next = *current
    }
    next.Balance += event.Amount
    return &next
}

// Returning nil deletes the read model.
func (SelfAccountBalance) Cleared(SelfBalanceCleared, *SelfAccountBalance) *SelfAccountBalance { return nil }

func registerSelfAccountBalance(registry *chronicle.Registry) (readmodels.Model[SelfAccountBalance], error) {
    if _, err := chronicle.RegisterEvent[SelfBalanceAdded](registry, events.WithID("self-balance-added")); err != nil {
        return readmodels.Model[SelfAccountBalance]{}, err
    }
    if _, err := chronicle.RegisterEvent[SelfBalanceCleared](registry, events.WithID("self-balance-cleared")); err != nil {
        return readmodels.Model[SelfAccountBalance]{}, err
    }
    model, err := chronicle.RegisterReadModel[SelfAccountBalance](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[SelfAccountBalance](registry, model, func() SelfAccountBalance { return SelfAccountBalance{} },
        reducers.WithID("self-account-balance"))
}
```
