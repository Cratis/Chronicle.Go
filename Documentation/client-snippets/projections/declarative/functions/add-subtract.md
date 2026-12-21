```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecFunctionsAccountOpened struct {
    Number string `json:"number"`
}

type DecFunctionsMoneyDeposited struct {
    Amount float64 `json:"amount"`
}

type DecFunctionsMoneyWithdrawn struct {
    Amount float64 `json:"amount"`
}

type DecFunctionsAccount struct {
    ID      string  `json:"id" chronicle:"key"`
    Number  string  `json:"number"`
    Balance float64 `json:"balance"`
}

func decFunctionsAccount(
    model readmodels.Model[DecFunctionsAccount],
    accountOpened events.Type[DecFunctionsAccountOpened],
    moneyDeposited events.Type[DecFunctionsMoneyDeposited],
    moneyWithdrawn events.Type[DecFunctionsMoneyWithdrawn],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("functions-add-subtract", model)
    projections.From(builder, accountOpened, func(from *projections.FromBuilder[DecFunctionsAccount, DecFunctionsAccountOpened]) {
        projections.Value(from, projections.Path[DecFunctionsAccount, float64]("balance"), 0.0)
    })
    projections.From(builder, moneyDeposited, func(from *projections.FromBuilder[DecFunctionsAccount, DecFunctionsMoneyDeposited]) {
        projections.Add(from, projections.Path[DecFunctionsAccount, float64]("balance"), projections.Path[DecFunctionsMoneyDeposited, float64]("amount"))
    })
    projections.From(builder, moneyWithdrawn, func(from *projections.FromBuilder[DecFunctionsAccount, DecFunctionsMoneyWithdrawn]) {
        projections.Subtract(from, projections.Path[DecFunctionsAccount, float64]("balance"), projections.Path[DecFunctionsMoneyWithdrawn, float64]("amount"))
    })
    return builder.Build()
}
```
