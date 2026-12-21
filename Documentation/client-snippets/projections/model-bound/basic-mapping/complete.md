```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbCompleteBankAccountOpened struct {
    AccountName    string  `json:"accountName"`
    InitialBalance float64 `json:"initialBalance"`
}

type MbCompleteBankAccountRenamed struct {
    NewName string `json:"newName"`
}

type MbCompleteFundsDeposited struct {
    Amount float64 `json:"amount"`
}

type MbCompleteFundsWithdrawn struct {
    Amount float64 `json:"amount"`
}

type MbCompleteBankAccount struct {
    ID      string  `json:"id" chronicle:"key"`
    Name    string  `json:"name" chronicle:"set(MbCompleteBankAccountOpened,from=accountName);set(MbCompleteBankAccountRenamed,from=newName)"`
    Balance float64 `json:"balance" chronicle:"set(MbCompleteBankAccountOpened,from=initialBalance);add(MbCompleteFundsDeposited,from=amount);subtract(MbCompleteFundsWithdrawn,from=amount)"`
}

func registerMbCompleteBankAccount(registry *chronicle.Registry) (readmodels.Model[MbCompleteBankAccount], error) {
    if _, err := chronicle.RegisterEvent[MbCompleteBankAccountOpened](registry, events.WithID("mb-complete-bank-account-opened")); err != nil {
        return readmodels.Model[MbCompleteBankAccount]{}, err
    }
    if _, err := chronicle.RegisterEvent[MbCompleteBankAccountRenamed](registry, events.WithID("mb-complete-bank-account-renamed")); err != nil {
        return readmodels.Model[MbCompleteBankAccount]{}, err
    }
    if _, err := chronicle.RegisterEvent[MbCompleteFundsDeposited](registry, events.WithID("mb-complete-funds-deposited")); err != nil {
        return readmodels.Model[MbCompleteBankAccount]{}, err
    }
    if _, err := chronicle.RegisterEvent[MbCompleteFundsWithdrawn](registry, events.WithID("mb-complete-funds-withdrawn")); err != nil {
        return readmodels.Model[MbCompleteBankAccount]{}, err
    }
    return chronicle.RegisterReadModel[MbCompleteBankAccount](registry)
}
```
