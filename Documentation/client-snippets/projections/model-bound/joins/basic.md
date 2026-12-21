```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbJ1OrderPlaced struct {
    CustomerID string  `json:"customerId"`
    Amount     float64 `json:"amount"`
}

type MbJ1CustomerCreated struct {
    Name string `json:"name"`
}

type MbJ1OrderSummary struct {
    OrderID      string  `json:"orderId" chronicle:"key"`
    Amount       float64 `json:"amount" chronicle:"set(MbJ1OrderPlaced,from=amount)"`
    CustomerID   string  `json:"customerId" chronicle:"set(MbJ1OrderPlaced,from=customerId)"`
    CustomerName string  `json:"customerName" chronicle:"join(MbJ1CustomerCreated,on=customerId,from=name)"`
}

func registerMbJ1OrderSummary(registry *chronicle.Registry) (readmodels.Model[MbJ1OrderSummary], error) {
    _, err := chronicle.RegisterEvent[MbJ1OrderPlaced](registry, events.WithID("mb-j1-order-placed"))
    if err != nil {
        return readmodels.Model[MbJ1OrderSummary]{}, err
    }
    _, err = chronicle.RegisterEvent[MbJ1CustomerCreated](registry, events.WithID("mb-j1-customer-created"))
    if err != nil {
        return readmodels.Model[MbJ1OrderSummary]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbJ1OrderSummary](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```
