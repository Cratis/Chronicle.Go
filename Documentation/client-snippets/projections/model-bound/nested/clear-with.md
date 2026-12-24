```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbNClearCommandSet struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type MbNClearCommandCleared struct{}

type MbNClearCommandItem struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type MbNClearSlice struct {
    ID      string               `json:"id" chronicle:"key"`
    Command *MbNClearCommandItem `json:"command" chronicle:"nested"`
}

func registerMbNClearSlice(registry *chronicle.Registry) (readmodels.Model[MbNClearSlice], error) {
    commandSet, err := chronicle.RegisterEvent[MbNClearCommandSet](registry, events.WithID("mb-n-clear-command-set"))
    if err != nil {
        return readmodels.Model[MbNClearSlice]{}, err
    }
    commandCleared, err := chronicle.RegisterEvent[MbNClearCommandCleared](registry, events.WithID("mb-n-clear-command-cleared"))
    if err != nil {
        return readmodels.Model[MbNClearSlice]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbNClearSlice](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(commandSet),
        projections.WithNodes(projections.Node[MbNClearCommandItem](
            projections.FromEvent(commandSet),
            projections.ClearWith(commandCleared)))))
}
```
