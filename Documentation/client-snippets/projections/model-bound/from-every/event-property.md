```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbFE5OrderConfirmed struct {
    Status string `json:"status"`
}

type MbFE5OrderShipped struct {
    Status string `json:"status"`
}

type MbFE5OrderStatus struct {
    ID            string `json:"id" chronicle:"key"`
    CurrentStatus string `json:"currentStatus" chronicle:"every(from=status)"`
}

func registerMbFE5OrderStatus(registry *chronicle.Registry) (readmodels.Model[MbFE5OrderStatus], error) {
    orderConfirmed, err := chronicle.RegisterEvent[MbFE5OrderConfirmed](registry, events.WithID("mb-f-e5-order-confirmed"))
    if err != nil {
        return readmodels.Model[MbFE5OrderStatus]{}, err
    }
    orderShipped, err := chronicle.RegisterEvent[MbFE5OrderShipped](registry, events.WithID("mb-f-e5-order-shipped"))
    if err != nil {
        return readmodels.Model[MbFE5OrderStatus]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbFE5OrderStatus](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(orderConfirmed),
        projections.FromEvent(orderShipped)))
}
```
