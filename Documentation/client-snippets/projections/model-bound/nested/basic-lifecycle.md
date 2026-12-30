```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbNBasicCommandSet struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type MbNBasicCommandCleared struct{}

type MbNBasicCommandItem struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type MbNBasicSlice struct {
    ID      string               `json:"id" chronicle:"key"`
    Name    string               `json:"name"`
    Command *MbNBasicCommandItem `json:"command" chronicle:"nested;clear(MbNBasicCommandCleared)"`
}

func registerMbNBasicSlice(registry *chronicle.Registry) (readmodels.Model[MbNBasicSlice], error) {
    commandSet, err := chronicle.RegisterEvent[MbNBasicCommandSet](registry, events.WithID("mb-n-basic-command-set"))
    if err != nil {
        return readmodels.Model[MbNBasicSlice]{}, err
    }
    _, err = chronicle.RegisterEvent[MbNBasicCommandCleared](registry, events.WithID("mb-n-basic-command-cleared"))
    if err != nil {
        return readmodels.Model[MbNBasicSlice]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbNBasicSlice](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(commandSet),
        projections.WithNodes(projections.Node[MbNBasicCommandItem](projections.FromEvent(commandSet)))))
}
```
