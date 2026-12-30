```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type FlBOrderPlaced struct {
    CustomerID  string  `json:"customerId"`
    TotalAmount float64 `json:"totalAmount"`
}

type FlBOrderShipped struct {
    ShippedAt time.Time `json:"shippedAt"`
}

type FlBOrderSummary struct {
    CustomerID  string     `json:"customerId" chronicle:"key"`
    TotalAmount float64    `json:"totalAmount"`
    ShippedAt   *time.Time `json:"shippedAt"`
}

func registerFlBOrderSummary(registry *chronicle.Registry) (readmodels.Model[FlBOrderSummary], error) {
    orderPlaced, err := chronicle.RegisterEvent[FlBOrderPlaced](registry, events.WithID("fl-b-order-placed"))
    if err != nil {
        return readmodels.Model[FlBOrderSummary]{}, err
    }
    orderShipped, err := chronicle.RegisterEvent[FlBOrderShipped](registry, events.WithID("fl-b-order-shipped"))
    if err != nil {
        return readmodels.Model[FlBOrderSummary]{}, err
    }
    model, err := chronicle.RegisterReadModel[FlBOrderSummary](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(orderPlaced, projections.UsingKey(projections.Path[FlBOrderPlaced, string]("customerId"))),
        projections.FromEvent(orderShipped)))
}
```
