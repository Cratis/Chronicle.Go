```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type Ep3AccountOpened struct {
    AccountID string `json:"accountId"`
}

type Ep3DepositMade struct {
    Amount float64 `json:"amount"`
}

type Ep3AccountClosed struct{}

type Ep3Account struct {
    ID        string  `json:"id" chronicle:"key"`
    AccountID string  `json:"accountId"`
    Balance   float64 `json:"balance"`
    IsActive  bool    `json:"isActive"`
}

func registerEp3AccountReducer(registry *chronicle.Registry) (readmodels.Model[Ep3Account], error) {
    if _, err := chronicle.RegisterEvent[Ep3AccountOpened](registry, events.WithID("ep3-account-opened")); err != nil {
        return readmodels.Model[Ep3Account]{}, err
    }
    if _, err := chronicle.RegisterEvent[Ep3DepositMade](registry, events.WithID("ep3-deposit-made")); err != nil {
        return readmodels.Model[Ep3Account]{}, err
    }
    if _, err := chronicle.RegisterEvent[Ep3AccountClosed](registry, events.WithID("ep3-account-closed")); err != nil {
        return readmodels.Model[Ep3Account]{}, err
    }
    m, err := chronicle.RegisterReadModel[Ep3Account](registry)
    if err != nil {
        return m, err
    }
    err = chronicle.RegisterReducerHandlers(registry, m, "ep3-account", []reducers.Handler{
        reducers.On(func(_ context.Context, event Ep3AccountOpened, _ *Ep3Account, ec events.Context) (*Ep3Account, error) {
            return &Ep3Account{ID: string(ec.SourceID), AccountID: event.AccountID, IsActive: true}, nil
        }),
        reducers.On(func(_ context.Context, event Ep3DepositMade, cur *Ep3Account, _ events.Context) (*Ep3Account, error) {
            // Skip if the account does not exist or is not active.
            if cur == nil || !cur.IsActive {
                return cur, nil
            }
            next := *cur
            next.Balance += event.Amount
            return &next, nil
        }),
        reducers.On(func(_ context.Context, _ Ep3AccountClosed, cur *Ep3Account, _ events.Context) (*Ep3Account, error) {
            if cur == nil {
                return nil, nil
            }
            next := *cur
            next.IsActive = false
            return &next, nil
        }),
    })
    return m, err
}
```
