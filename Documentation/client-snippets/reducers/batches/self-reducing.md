```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
    "github.com/cratis/chronicle.go/observation"
)

type BtBMoneyDeposited struct {
    Amount float64 `json:"amount"`
}

type BtBMoneyWithdrawn struct {
    Amount float64 `json:"amount"`
}

type BtBAccountBalance struct {
    ID      string  `json:"id" chronicle:"key"`
    Balance float64 `json:"balance"`
}

type btBAccountBalanceFolds struct{}

func (btBAccountBalanceFolds) Reduce(batch *observation.EventBatch, current *BtBAccountBalance) *BtBAccountBalance {
    next := BtBAccountBalance{}
    if current != nil {
        next = *current
    }
    for _, item := range batch.All() {
        switch event := item.Event.(type) {
        case BtBMoneyDeposited:
            next.Balance += event.Amount
        case BtBMoneyWithdrawn:
            next.Balance -= event.Amount
        }
    }
    return &next
}

func registerBtBAccountBalance(registry *chronicle.Registry) (readmodels.Model[BtBAccountBalance], error) {
    if _, err := chronicle.RegisterEvent[BtBMoneyDeposited](registry, events.WithID("bt-b-money-deposited")); err != nil {
        return readmodels.Model[BtBAccountBalance]{}, err
    }
    if _, err := chronicle.RegisterEvent[BtBMoneyWithdrawn](registry, events.WithID("bt-b-money-withdrawn")); err != nil {
        return readmodels.Model[BtBAccountBalance]{}, err
    }
    model, err := chronicle.RegisterReadModel[BtBAccountBalance](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[btBAccountBalanceFolds](registry, model, func() btBAccountBalanceFolds { return btBAccountBalanceFolds{} },
        reducers.WithBatchMethod("Reduce",
            observation.Observes[BtBMoneyDeposited](),
            observation.Observes[BtBMoneyWithdrawn]()))
}
```
