```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbNMultiCommandSet struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type MbNMultiCommandCleared struct{}

type MbNMultiValidationConfigured struct {
    Rules    string `json:"rules"`
    IsStrict bool   `json:"isStrict"`
}

type MbNMultiValidationRemoved struct{}

type MbNMultiCommandItem struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type MbNMultiValidationConfig struct {
    Rules    string `json:"rules"`
    IsStrict bool   `json:"isStrict"`
}

type MbNMultiSlice struct {
    ID         string                    `json:"id" chronicle:"key"`
    Name       string                    `json:"name"`
    Command    *MbNMultiCommandItem      `json:"command" chronicle:"nested"`
    Validation *MbNMultiValidationConfig `json:"validation" chronicle:"nested"`
}

func registerMbNMultiSlice(registry *chronicle.Registry) (readmodels.Model[MbNMultiSlice], error) {
    commandSet, err := chronicle.RegisterEvent[MbNMultiCommandSet](registry, events.WithID("mb-n-multi-command-set"))
    if err != nil {
        return readmodels.Model[MbNMultiSlice]{}, err
    }
    commandCleared, err := chronicle.RegisterEvent[MbNMultiCommandCleared](registry, events.WithID("mb-n-multi-command-cleared"))
    if err != nil {
        return readmodels.Model[MbNMultiSlice]{}, err
    }
    validationConfigured, err := chronicle.RegisterEvent[MbNMultiValidationConfigured](registry, events.WithID("mb-n-multi-validation-configured"))
    if err != nil {
        return readmodels.Model[MbNMultiSlice]{}, err
    }
    validationRemoved, err := chronicle.RegisterEvent[MbNMultiValidationRemoved](registry, events.WithID("mb-n-multi-validation-removed"))
    if err != nil {
        return readmodels.Model[MbNMultiSlice]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbNMultiSlice](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(commandSet),
        projections.WithNodes(
            projections.Node[MbNMultiCommandItem](projections.FromEvent(commandSet), projections.ClearWith(commandCleared)),
            projections.Node[MbNMultiValidationConfig](projections.FromEvent(validationConfigured), projections.ClearWith(validationRemoved)))))
}
```
