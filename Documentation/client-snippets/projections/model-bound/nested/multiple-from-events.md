```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbNMultiFromCommandSet struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type MbNMultiFromCommandRenamed struct {
    Name string `json:"name"`
}

type MbNMultiFromCommandSchemaUpdated struct {
    Schema string `json:"schema"`
}

type MbNMultiFromCommandCleared struct{}

type MbNMultiFromCommandItem struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type MbNMultiFromSlice struct {
    ID      string                   `json:"id" chronicle:"key"`
    Command *MbNMultiFromCommandItem `json:"command" chronicle:"nested"`
}

func registerMbNMultiFromSlice(registry *chronicle.Registry) (readmodels.Model[MbNMultiFromSlice], error) {
    commandSet, err := chronicle.RegisterEvent[MbNMultiFromCommandSet](registry, events.WithID("mb-n-multi-from-command-set"))
    if err != nil {
        return readmodels.Model[MbNMultiFromSlice]{}, err
    }
    commandRenamed, err := chronicle.RegisterEvent[MbNMultiFromCommandRenamed](registry, events.WithID("mb-n-multi-from-command-renamed"))
    if err != nil {
        return readmodels.Model[MbNMultiFromSlice]{}, err
    }
    commandSchemaUpdated, err := chronicle.RegisterEvent[MbNMultiFromCommandSchemaUpdated](registry, events.WithID("mb-n-multi-from-command-schema-updated"))
    if err != nil {
        return readmodels.Model[MbNMultiFromSlice]{}, err
    }
    commandCleared, err := chronicle.RegisterEvent[MbNMultiFromCommandCleared](registry, events.WithID("mb-n-multi-from-command-cleared"))
    if err != nil {
        return readmodels.Model[MbNMultiFromSlice]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbNMultiFromSlice](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(commandSet),
        projections.WithNodes(projections.Node[MbNMultiFromCommandItem](
            projections.FromEvent(commandSet),
            projections.FromEvent(commandRenamed),
            projections.FromEvent(commandSchemaUpdated),
            projections.ClearWith(commandCleared)))))
}
```
