```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type ArchMbItemAdded struct {
    Category string `json:"category"`
}

type ArchMbSummary struct {
    Category string `json:"category" chronicle:"key"`
    Count    int32  `json:"count" chronicle:"count(ArchMbItemAdded)"`
}

func registerArchMbSummary(registry *chronicle.Registry) (readmodels.Model[ArchMbSummary], error) {
    itemAdded, err := chronicle.RegisterEvent[ArchMbItemAdded](registry, events.WithID("arch-mb-item-added"))
    if err != nil {
        return readmodels.Model[ArchMbSummary]{}, err
    }
    model, err := chronicle.RegisterReadModel[ArchMbSummary](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(itemAdded, projections.UsingKey(projections.Path[ArchMbItemAdded, string]("category")))))
}
```
