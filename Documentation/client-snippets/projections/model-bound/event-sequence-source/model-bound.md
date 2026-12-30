```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbES2OrderPlaced struct {
    Amount float64 `json:"amount"`
}

type MbES2OrderSummary struct {
    ID          string  `json:"id" chronicle:"key"`
    TotalAmount float64 `json:"totalAmount" chronicle:"set(MbES2OrderPlaced,from=amount)"`
}

func registerMbES2OrderSummary(registry *chronicle.Registry) (readmodels.Model[MbES2OrderSummary], error) {
    _, err := chronicle.RegisterEvent[MbES2OrderPlaced](registry, events.WithID("mb-e-s2-order-placed"))
    if err != nil {
        return readmodels.Model[MbES2OrderSummary]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbES2OrderSummary](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.WithEventSequence(events.SequenceID("custom-sequence"))))
}
```
