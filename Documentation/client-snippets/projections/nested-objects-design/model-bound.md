```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type NodMSliceCreated struct {
    Name string `json:"name"`
}

type NodMCommandSetForSlice struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type NodMCommandClearedForSlice struct{}

type NodMCommandItem struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type NodMSlice struct {
    ID      string           `json:"id" chronicle:"key"`
    Name    string           `json:"name"`
    Command *NodMCommandItem `json:"command" chronicle:"nested"`
}

func registerNodMSlice(registry *chronicle.Registry) (readmodels.Model[NodMSlice], error) {
    sliceCreated, err := chronicle.RegisterEvent[NodMSliceCreated](registry, events.WithID("nod-m-slice-created"))
    if err != nil {
        return readmodels.Model[NodMSlice]{}, err
    }
    commandSetForSlice, err := chronicle.RegisterEvent[NodMCommandSetForSlice](registry, events.WithID("nod-m-command-set-for-slice"))
    if err != nil {
        return readmodels.Model[NodMSlice]{}, err
    }
    commandClearedForSlice, err := chronicle.RegisterEvent[NodMCommandClearedForSlice](registry, events.WithID("nod-m-command-cleared-for-slice"))
    if err != nil {
        return readmodels.Model[NodMSlice]{}, err
    }
    model, err := chronicle.RegisterReadModel[NodMSlice](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(sliceCreated),
        projections.WithNodes(projections.Node[NodMCommandItem](
            projections.FromEvent(commandSetForSlice),
            projections.ClearWith(commandClearedForSlice)))))
}
```
