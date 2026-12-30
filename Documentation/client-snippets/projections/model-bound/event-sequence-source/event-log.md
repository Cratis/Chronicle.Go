```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbES1LocalEvent struct {
    Data string `json:"data"`
}

type MbES1LocalSnapshot struct {
    ID   string `json:"id" chronicle:"key"`
    Data string `json:"data" chronicle:"set(MbES1LocalEvent,from=data)"`
}

func registerMbES1LocalSnapshot(registry *chronicle.Registry) (readmodels.Model[MbES1LocalSnapshot], error) {
    _, err := chronicle.RegisterEvent[MbES1LocalEvent](registry, events.WithID("mb-e-s1-local-event"))
    if err != nil {
        return readmodels.Model[MbES1LocalSnapshot]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbES1LocalSnapshot](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.WithEventLog()))
}
```
