```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type FlDOrderPlaced struct {
    CustomerID  string  `json:"customerId"`
    TotalAmount float64 `json:"totalAmount"`
}

type FlDPremiumOrderTotals struct {
    ID    string  `json:"id" chronicle:"key"`
    Count int32   `json:"count"`
    Total float64 `json:"total"`
}

func registerPremiumOrderTotals(registry *chronicle.Registry) (readmodels.Model[FlDPremiumOrderTotals], error) {
    if _, err := chronicle.RegisterEvent[FlDOrderPlaced](registry, events.WithID("filtering-reducer-order-placed")); err != nil {
        return readmodels.Model[FlDPremiumOrderTotals]{}, err
    }
    model, err := chronicle.RegisterReadModel[FlDPremiumOrderTotals](registry)
    if err != nil {
        return model, err
    }
    err = chronicle.RegisterReducerHandlers(registry, model, "premium-order-totals", []reducers.Handler{
        reducers.On(func(_ context.Context, event FlDOrderPlaced, current *FlDPremiumOrderTotals, ec events.Context) (*FlDPremiumOrderTotals, error) {
            next := FlDPremiumOrderTotals{ID: string(ec.SourceID)}
            if current != nil {
                next = *current
            }
            next.Count++
            next.Total += event.TotalAmount
            return &next, nil
        }),
    }, reducers.WithEventTagFilter("premium"))
    return model, err
}
```
