```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type ConfiguredBalanceAdded struct {
    Amount float64 `json:"amount"`
}

type ConfiguredSelfBalance struct {
    ID      string  `json:"id" chronicle:"key"`
    Balance float64 `json:"balance"`
}

func (ConfiguredSelfBalance) Added(event ConfiguredBalanceAdded, current *ConfiguredSelfBalance, ec events.Context) *ConfiguredSelfBalance {
    next := ConfiguredSelfBalance{ID: string(ec.SourceID)}
    if current != nil {
        next = *current
    }
    next.Balance += event.Amount
    return &next
}

func registerConfiguredSelfBalance(registry *chronicle.Registry) (readmodels.Model[ConfiguredSelfBalance], error) {
    if _, err := chronicle.RegisterEvent[ConfiguredBalanceAdded](registry, events.WithID("configured-balance-added")); err != nil {
        return readmodels.Model[ConfiguredSelfBalance]{}, err
    }
    model, err := chronicle.RegisterReadModel[ConfiguredSelfBalance](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[ConfiguredSelfBalance](registry, model, func() ConfiguredSelfBalance { return ConfiguredSelfBalance{} },
        reducers.WithID("verified-balances"),
        reducers.WithEventSequence("account-events"),
        reducers.WithEventTagFilter("verified"),
        reducers.WithEventSourceType("Account"),
        reducers.WithEventStreamType("Payments"),
        reducers.WithTags("finance"))
}
```
