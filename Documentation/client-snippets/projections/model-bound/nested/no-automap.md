```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbNNoAutoCommandSet struct {
    CommandName string `json:"commandName"`
    Schema      string `json:"schema"`
}

type MbNNoAutoCommandCleared struct{}

type MbNNoAutoCommandItem struct {
    Name   string `json:"name" chronicle:"no-auto;set(MbNNoAutoCommandSet,from=commandName)"`
    Schema string `json:"schema" chronicle:"no-auto;set(MbNNoAutoCommandSet,from=schema)"`
}

type MbNNoAutoSlice struct {
    ID      string                `json:"id" chronicle:"key"`
    Command *MbNNoAutoCommandItem `json:"command" chronicle:"nested"`
}

func registerMbNNoAutoSlice(registry *chronicle.Registry) (readmodels.Model[MbNNoAutoSlice], error) {
    commandSet, err := chronicle.RegisterEvent[MbNNoAutoCommandSet](registry, events.WithID("mb-n-no-auto-command-set"))
    if err != nil {
        return readmodels.Model[MbNNoAutoSlice]{}, err
    }
    commandCleared, err := chronicle.RegisterEvent[MbNNoAutoCommandCleared](registry, events.WithID("mb-n-no-auto-command-cleared"))
    if err != nil {
        return readmodels.Model[MbNNoAutoSlice]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbNNoAutoSlice](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(commandSet),
        projections.WithNodes(projections.Node[MbNNoAutoCommandItem](
            projections.FromEvent(commandSet),
            projections.NoAutoMap(),
            projections.ClearWith(commandCleared)))))
}
```
