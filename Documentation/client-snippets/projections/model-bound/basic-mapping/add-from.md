```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbAddAccountOpenedForDeposits struct {
    InitialBalance float64 `json:"initialBalance"`
}

type MbAddDepositMadeForBalance struct {
    Amount float64 `json:"amount"`
}

type MbAddDepositAccount struct {
    ID      string  `json:"id" chronicle:"key"`
    Balance float64 `json:"balance" chronicle:"set(MbAddAccountOpenedForDeposits,from=initialBalance);add(MbAddDepositMadeForBalance,from=amount)"`
}

func registerMbAddDepositAccount(registry *chronicle.Registry) (readmodels.Model[MbAddDepositAccount], error) {
    if _, err := chronicle.RegisterEvent[MbAddAccountOpenedForDeposits](registry, events.WithID("mb-add-account-opened-for-deposits")); err != nil {
        return readmodels.Model[MbAddDepositAccount]{}, err
    }
    if _, err := chronicle.RegisterEvent[MbAddDepositMadeForBalance](registry, events.WithID("mb-add-deposit-made-for-balance")); err != nil {
        return readmodels.Model[MbAddDepositAccount]{}, err
    }
    return chronicle.RegisterReadModel[MbAddDepositAccount](registry)
}
```
