```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbCK1OrderPlaced struct {
    CustomerName string    `json:"customerName"`
    PlacedAt     time.Time `json:"placedAt"`
}

type MbCK1GlobalOrderSummary struct {
    ID            string    `json:"id" chronicle:"key"`
    LastCustomer  string    `json:"lastCustomer" chronicle:"set(MbCK1OrderPlaced,from=customerName)"`
    LastOrderDate time.Time `json:"lastOrderDate" chronicle:"set(MbCK1OrderPlaced,from=placedAt)"`
}

func registerMbCK1GlobalOrderSummary(registry *chronicle.Registry) (readmodels.Model[MbCK1GlobalOrderSummary], error) {
    orderPlaced, err := chronicle.RegisterEvent[MbCK1OrderPlaced](registry, events.WithID("mb-c-k1-order-placed"))
    if err != nil {
        return readmodels.Model[MbCK1GlobalOrderSummary]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbCK1GlobalOrderSummary](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(orderPlaced, projections.UsingConstantKey("global"))))
}
```
