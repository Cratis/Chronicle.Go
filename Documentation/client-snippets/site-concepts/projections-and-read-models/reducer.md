```go
import (
    "context"
    "time"

    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type DepositMade struct {
    Amount float64 `json:"amount"`
}

type WithdrawalMade struct {
    Amount float64 `json:"amount"`
}

type AccountBalance struct {
    ID          string    `json:"id" chronicle:"key"`
    Balance     float64   `json:"balance"`
    LastUpdated time.Time `json:"lastUpdated"`
}

func registerAccountBalance(registry *chronicle.Registry) (readmodels.Model[AccountBalance], error) {
    if _, err := chronicle.RegisterEvent[DepositMade](registry, events.WithID("deposit-made")); err != nil {
        return readmodels.Model[AccountBalance]{}, err
    }
    if _, err := chronicle.RegisterEvent[WithdrawalMade](registry, events.WithID("withdrawal-made")); err != nil {
        return readmodels.Model[AccountBalance]{}, err
    }
    model, err := chronicle.RegisterReadModel[AccountBalance](registry)
    if err != nil {
        return model, err
    }

    // A nil current state means the account has no balance yet.
    apply := func(current *AccountBalance, delta float64, context events.Context) *AccountBalance {
        next := AccountBalance{ID: string(context.SourceID), LastUpdated: context.Occurred}
        if current != nil {
            next.Balance = current.Balance
        }
        next.Balance += delta
        return &next
    }

    return model, chronicle.RegisterReducerHandlers(registry, model, "account-balance", []reducers.Handler{
        reducers.On(func(_ context.Context, event DepositMade, current *AccountBalance, context events.Context) (*AccountBalance, error) {
            return apply(current, event.Amount, context), nil
        }),
        reducers.On(func(_ context.Context, event WithdrawalMade, current *AccountBalance, context events.Context) (*AccountBalance, error) {
            return apply(current, -event.Amount, context), nil
        }),
    })
}
```
