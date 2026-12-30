```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type Ep9SkipItemAdded struct {
    Price float64 `json:"price"`
}

type Ep9SkipOrderSummary struct {
    ID    string  `json:"id" chronicle:"key"`
    Total float64 `json:"total"`
}

func registerEp9SkipOrderSummaryReducer(registry *chronicle.Registry) (readmodels.Model[Ep9SkipOrderSummary], error) {
    if _, err := chronicle.RegisterEvent[Ep9SkipItemAdded](registry, events.WithID("ep9-skip-item-added")); err != nil {
        return readmodels.Model[Ep9SkipOrderSummary]{}, err
    }
    m, err := chronicle.RegisterReadModel[Ep9SkipOrderSummary](registry)
    if err != nil {
        return m, err
    }
    err = chronicle.RegisterReducerHandlers(registry, m, "ep9-skip-order-summary", []reducers.Handler{
        reducers.On(func(_ context.Context, event Ep9SkipItemAdded, cur *Ep9SkipOrderSummary, _ events.Context) (*Ep9SkipOrderSummary, error) {
            // Cannot add items if the order does not exist.
            if cur == nil {
                return nil, nil
            }
            next := *cur
            next.Total += event.Price
            return &next, nil
        }),
    })
    return m, err
}
```
