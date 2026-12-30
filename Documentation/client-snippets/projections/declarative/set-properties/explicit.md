```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecSetPropsCustomer struct {
    Name  string `json:"name"`
    Email string `json:"email"`
}

type DecSetPropsAccountOpened struct {
    Number    string            `json:"number"`
    Owner     DecSetPropsCustomer `json:"owner"`
    Timestamp time.Time         `json:"timestamp"`
}

type DecSetPropsMoneyDeposited struct {
    Amount    float64   `json:"amount"`
    Timestamp time.Time `json:"timestamp"`
}

type DecSetPropsAccount struct {
    ID              string     `json:"id" chronicle:"key"`
    AccountNumber   string     `json:"accountNumber"`
    CustomerName    string     `json:"customerName"`
    Balance         float64    `json:"balance"`
    IsActive        bool       `json:"isActive"`
    OpenedAt        time.Time  `json:"openedAt"`
    LastTransaction *time.Time `json:"lastTransaction"`
}

func explicitAccount(model readmodels.Model[DecSetPropsAccount], opened events.Type[DecSetPropsAccountOpened], deposited events.Type[DecSetPropsMoneyDeposited]) (projections.Declaration, error) {
    builder := projections.NewBuilder("explicitAccount", model)
    projections.From(builder, opened, func(from *projections.FromBuilder[DecSetPropsAccount, DecSetPropsAccountOpened]) {
        projections.Map(from, projections.Path[DecSetPropsAccount, string]("accountNumber"), projections.Path[DecSetPropsAccountOpened, string]("number"))
        projections.Map(from, projections.Path[DecSetPropsAccount, string]("customerName"), projections.Path[DecSetPropsAccountOpened, string]("owner.name"))
        projections.Value(from, projections.Path[DecSetPropsAccount, float64]("balance"), 42.0)
        projections.Value(from, projections.Path[DecSetPropsAccount, bool]("isActive"), true)
        projections.Map(from, projections.Path[DecSetPropsAccount, time.Time]("openedAt"), projections.Path[DecSetPropsAccountOpened, time.Time]("timestamp"))
    })
    projections.From(builder, deposited, func(from *projections.FromBuilder[DecSetPropsAccount, DecSetPropsMoneyDeposited]) {
        projections.Map(from, projections.Path[DecSetPropsAccount, float64]("balance"), projections.Path[DecSetPropsMoneyDeposited, float64]("amount"))
        projections.MapAs(from, projections.Path[DecSetPropsAccount, *time.Time]("lastTransaction"), projections.Path[DecSetPropsMoneyDeposited, time.Time]("timestamp"))
    })
    return builder.Build()
}
```
