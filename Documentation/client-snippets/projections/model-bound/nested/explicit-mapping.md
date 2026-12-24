```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbNExplicitCommandSet struct {
    CommandName string `json:"commandName"`
    JsonSchema  string `json:"jsonSchema"`
}

type MbNExplicitCommandSchemaUpdated struct {
    UpdatedSchema string `json:"updatedSchema"`
}

type MbNExplicitCommandCleared struct{}

type MbNExplicitCommandItem struct {
    Name   string `json:"name" chronicle:"set(MbNExplicitCommandSet,from=commandName)"`
    Schema string `json:"schema" chronicle:"set(MbNExplicitCommandSet,from=jsonSchema);set(MbNExplicitCommandSchemaUpdated,from=updatedSchema)"`
}

type MbNExplicitSlice struct {
    ID      string                  `json:"id" chronicle:"key"`
    Command *MbNExplicitCommandItem `json:"command" chronicle:"nested"`
}

func registerMbNExplicitSlice(registry *chronicle.Registry) (readmodels.Model[MbNExplicitSlice], error) {
    commandSet, err := chronicle.RegisterEvent[MbNExplicitCommandSet](registry, events.WithID("mb-n-explicit-command-set"))
    if err != nil {
        return readmodels.Model[MbNExplicitSlice]{}, err
    }
    commandSchemaUpdated, err := chronicle.RegisterEvent[MbNExplicitCommandSchemaUpdated](registry, events.WithID("mb-n-explicit-command-schema-updated"))
    if err != nil {
        return readmodels.Model[MbNExplicitSlice]{}, err
    }
    commandCleared, err := chronicle.RegisterEvent[MbNExplicitCommandCleared](registry, events.WithID("mb-n-explicit-command-cleared"))
    if err != nil {
        return readmodels.Model[MbNExplicitSlice]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbNExplicitSlice](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(commandSet),
        projections.WithNodes(projections.Node[MbNExplicitCommandItem](
            projections.FromEvent(commandSet),
            projections.FromEvent(commandSchemaUpdated),
            projections.ClearWith(commandCleared)))))
}
```
