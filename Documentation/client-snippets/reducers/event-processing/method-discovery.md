```go
import (
    "time"
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type Ep5OrderCreated struct {
    OrderID string `json:"orderId"`
}

type Ep5ItemAdded struct {
    Price float64 `json:"price"`
}

type Ep5OrderSummary struct {
    ID          string    `json:"id" chronicle:"key"`
    OrderID     string    `json:"orderId"`
    Total       float64   `json:"total"`
    LastUpdated time.Time `json:"lastUpdated"`
}

func registerEp5OrderSummaryReducer(registry *chronicle.Registry) (readmodels.Model[Ep5OrderSummary], error) {
    if _, err := chronicle.RegisterEvent[Ep5OrderCreated](registry, events.WithID("ep5-order-created")); err != nil {
        return readmodels.Model[Ep5OrderSummary]{}, err
    }
    if _, err := chronicle.RegisterEvent[Ep5ItemAdded](registry, events.WithID("ep5-item-added")); err != nil {
        return readmodels.Model[Ep5OrderSummary]{}, err
    }
    m, err := chronicle.RegisterReadModel[Ep5OrderSummary](registry)
    if err != nil {
        return m, err
    }
    err = chronicle.RegisterReducerHandlers(registry, m, "ep5-order-summary", []reducers.Handler{
        reducers.On(func(_ context.Context, event Ep5OrderCreated, _ *Ep5OrderSummary, ec events.Context) (*Ep5OrderSummary, error) {
            return &Ep5OrderSummary{ID: string(ec.SourceID), OrderID: event.OrderID, LastUpdated: ec.Occurred}, nil
        }),
        reducers.On(func(_ context.Context, event Ep5ItemAdded, cur *Ep5OrderSummary, ec events.Context) (*Ep5OrderSummary, error) {
            if cur == nil {
                return nil, nil // Skip if no order exists.
            }
            next := *cur
            next.Total += event.Price
            next.LastUpdated = ec.Occurred
            return &next, nil
        }),
    })
    return m, err
}
```
