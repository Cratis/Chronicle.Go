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

func combinedAccount(model readmodels.Model[DecSetPropsAccount], opened events.Type[DecSetPropsAccountOpened], deposited events.Type[DecSetPropsMoneyDeposited]) (projections.Declaration, error) {
    builder := projections.NewBuilder("combinedAccount", model)
    projections.From(builder, opened, func(from *projections.FromBuilder[DecSetPropsAccount, DecSetPropsAccountOpened]) {
        // Custom mapping for a nested property.
        projections.Map(from, projections.Path[DecSetPropsAccount, string]("customerName"), projections.Path[DecSetPropsAccountOpened, string]("owner.name"))
        // Custom mapping for a constant.
        projections.Value(from, projections.Path[DecSetPropsAccount, bool]("isActive"), true)
    })
    // AutoMap maps Amount-like properties that share a name.
    projections.From(builder, deposited, nil)
    return builder.Build()
}
```
