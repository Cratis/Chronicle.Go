```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type AccountOpened struct {
    Owner          string  `json:"owner"`
    InitialBalance float64 `json:"initialBalance"`
}

type DepositMade struct {
    Amount float64 `json:"amount"`
}

type WithdrawalMade struct {
    Amount float64 `json:"amount"`
}

func registerAccountEvents(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[AccountOpened](registry, events.WithID("account-opened")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[DepositMade](registry, events.WithID("deposit-made")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[WithdrawalMade](registry, events.WithID("withdrawal-made"))
    return err
}
```
