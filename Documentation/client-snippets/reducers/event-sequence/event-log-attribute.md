```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type EsALogOrderPlaced struct {
    OrderID string `json:"orderId"`
}

type EsALocalOrderSummary struct {
    ID          string    `json:"id" chronicle:"key"`
    OrderCount  int32     `json:"orderCount"`
    LastOrderAt time.Time `json:"lastOrderAt"`
}

type esALocalOrderSummaryReducer struct{}

func (esALocalOrderSummaryReducer) LogOrderPlaced(_ EsALogOrderPlaced, cur *EsALocalOrderSummary, ec events.Context) *EsALocalOrderSummary {
    next := EsALocalOrderSummary{ID: string(ec.SourceID)}
    if cur != nil {
        next = *cur
    }
    next.OrderCount++
    next.LastOrderAt = ec.Occurred
    return &next
}

func registerEsALocalOrderSummary(registry *chronicle.Registry) (readmodels.Model[EsALocalOrderSummary], error) {
    if _, err := chronicle.RegisterEvent[EsALogOrderPlaced](registry, events.WithID("es-a-log-order-placed")); err != nil {
        return readmodels.Model[EsALocalOrderSummary]{}, err
    }
    model, err := chronicle.RegisterReadModel[EsALocalOrderSummary](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[esALocalOrderSummaryReducer](registry, model, func() esALocalOrderSummaryReducer { return esALocalOrderSummaryReducer{} },
        reducers.WithEventLog())
}
```
