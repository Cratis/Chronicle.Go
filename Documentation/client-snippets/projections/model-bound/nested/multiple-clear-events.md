```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbNMultiClearCommandSet struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type MbNMultiClearCommandCleared struct{}

type MbNMultiClearSliceArchived struct{}

type MbNMultiClearCommandItem struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type MbNMultiClearSlice struct {
    ID      string                    `json:"id" chronicle:"key"`
    Command *MbNMultiClearCommandItem `json:"command" chronicle:"nested"`
}

func registerMbNMultiClearSlice(registry *chronicle.Registry) (readmodels.Model[MbNMultiClearSlice], error) {
    commandSet, err := chronicle.RegisterEvent[MbNMultiClearCommandSet](registry, events.WithID("mb-n-multi-clear-command-set"))
    if err != nil {
        return readmodels.Model[MbNMultiClearSlice]{}, err
    }
    commandCleared, err := chronicle.RegisterEvent[MbNMultiClearCommandCleared](registry, events.WithID("mb-n-multi-clear-command-cleared"))
    if err != nil {
        return readmodels.Model[MbNMultiClearSlice]{}, err
    }
    sliceArchived, err := chronicle.RegisterEvent[MbNMultiClearSliceArchived](registry, events.WithID("mb-n-multi-clear-slice-archived"))
    if err != nil {
        return readmodels.Model[MbNMultiClearSlice]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbNMultiClearSlice](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(commandSet),
        projections.WithNodes(projections.Node[MbNMultiClearCommandItem](
            projections.FromEvent(commandSet),
            projections.ClearWith(commandCleared),
            projections.ClearWith(sliceArchived)))))
}
```
