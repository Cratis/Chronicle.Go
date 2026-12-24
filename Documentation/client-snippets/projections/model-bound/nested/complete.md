```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbNCompleteSliceCreated struct {
    Name string `json:"name"`
}

type MbNCompleteCommandSet struct {
    CommandID   string `json:"commandId"`
    Name        string `json:"name"`
    Schema      string `json:"schema"`
    Rules       string `json:"rules"`
    StateSchema string `json:"stateSchema"`
}

type MbNCompleteCommandRenamed struct {
    CommandID string `json:"commandId"`
    Name      string `json:"name"`
}

type MbNCompleteCommandDefinitionUpdated struct {
    CommandID   string `json:"commandId"`
    Schema      string `json:"schema"`
    Rules       string `json:"rules"`
    StateSchema string `json:"stateSchema"`
}

type MbNCompleteCommandCleared struct{}

type MbNCompleteCommandItem struct {
    CommandID   string `json:"commandId" chronicle:"set(MbNCompleteCommandSet,from=commandId)"`
    Name        string `json:"name" chronicle:"set(MbNCompleteCommandSet,from=name);set(MbNCompleteCommandRenamed,from=name)"`
    Schema      string `json:"schema" chronicle:"set(MbNCompleteCommandSet,from=schema);set(MbNCompleteCommandDefinitionUpdated,from=schema)"`
    Rules       string `json:"rules" chronicle:"set(MbNCompleteCommandSet,from=rules);set(MbNCompleteCommandDefinitionUpdated,from=rules)"`
    StateSchema string `json:"stateSchema" chronicle:"set(MbNCompleteCommandSet,from=stateSchema);set(MbNCompleteCommandDefinitionUpdated,from=stateSchema)"`
}

type MbNCompleteSlice struct {
    ID      string                  `json:"id" chronicle:"key"`
    Name    string                  `json:"name"`
    Command *MbNCompleteCommandItem `json:"command" chronicle:"nested;clear(MbNCompleteCommandCleared)"`
}

func registerMbNCompleteSlice(registry *chronicle.Registry) (readmodels.Model[MbNCompleteSlice], error) {
    sliceCreated, err := chronicle.RegisterEvent[MbNCompleteSliceCreated](registry, events.WithID("mb-n-complete-slice-created"))
    if err != nil {
        return readmodels.Model[MbNCompleteSlice]{}, err
    }
    commandSet, err := chronicle.RegisterEvent[MbNCompleteCommandSet](registry, events.WithID("mb-n-complete-command-set"))
    if err != nil {
        return readmodels.Model[MbNCompleteSlice]{}, err
    }
    commandRenamed, err := chronicle.RegisterEvent[MbNCompleteCommandRenamed](registry, events.WithID("mb-n-complete-command-renamed"))
    if err != nil {
        return readmodels.Model[MbNCompleteSlice]{}, err
    }
    commandDefinitionUpdated, err := chronicle.RegisterEvent[MbNCompleteCommandDefinitionUpdated](registry, events.WithID("mb-n-complete-command-definition-updated"))
    if err != nil {
        return readmodels.Model[MbNCompleteSlice]{}, err
    }
    _, err = chronicle.RegisterEvent[MbNCompleteCommandCleared](registry, events.WithID("mb-n-complete-command-cleared"))
    if err != nil {
        return readmodels.Model[MbNCompleteSlice]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbNCompleteSlice](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(sliceCreated),
        projections.WithNodes(projections.Node[MbNCompleteCommandItem](
            projections.FromEvent(commandSet),
            projections.FromEvent(commandRenamed),
            projections.FromEvent(commandDefinitionUpdated)))))
}
```
