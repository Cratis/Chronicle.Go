```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbSubBalanceAccountOpened struct {
    InitialBalance float64 `json:"initialBalance"`
}

type MbSubBalanceDepositMade struct {
    Amount float64 `json:"amount"`
}

type MbSubBalanceWithdrawalMade struct {
    Amount float64 `json:"amount"`
}

type MbSubBalanceAccount struct {
    ID      string  `json:"id" chronicle:"key"`
    Balance float64 `json:"balance" chronicle:"set(MbSubBalanceAccountOpened,from=initialBalance);add(MbSubBalanceDepositMade,from=amount);subtract(MbSubBalanceWithdrawalMade,from=amount)"`
}

func registerMbSubBalanceAccount(registry *chronicle.Registry) (readmodels.Model[MbSubBalanceAccount], error) {
    if _, err := chronicle.RegisterEvent[MbSubBalanceAccountOpened](registry, events.WithID("mb-sub-balance-account-opened")); err != nil {
        return readmodels.Model[MbSubBalanceAccount]{}, err
    }
    if _, err := chronicle.RegisterEvent[MbSubBalanceDepositMade](registry, events.WithID("mb-sub-balance-deposit-made")); err != nil {
        return readmodels.Model[MbSubBalanceAccount]{}, err
    }
    if _, err := chronicle.RegisterEvent[MbSubBalanceWithdrawalMade](registry, events.WithID("mb-sub-balance-withdrawal-made")); err != nil {
        return readmodels.Model[MbSubBalanceAccount]{}, err
    }
    return chronicle.RegisterReadModel[MbSubBalanceAccount](registry)
}
```
