```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecSetPropsAccount struct {
    ID              string     `json:"id" chronicle:"key"`
    AccountNumber   string     `json:"accountNumber"`
    CustomerName    string     `json:"customerName"`
    Balance         float64    `json:"balance"`
    IsActive        bool       `json:"isActive"`
    OpenedAt        time.Time  `json:"openedAt"`
    LastTransaction *time.Time `json:"lastTransaction"`
}

func registerSetPropertiesAccount(registry *chronicle.Registry) (readmodels.Model[DecSetPropsAccount], error) {
    return chronicle.RegisterReadModel[DecSetPropsAccount](registry)
}
```
