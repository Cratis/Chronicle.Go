```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type NodRSliceCreated struct {
    Name string `json:"name"`
}

type NodRCommandSet struct {
    Name string `json:"name"`
}

type NodRCommandCleared struct{}

type NodRValidationConfigured struct {
    Rules string `json:"rules"`
}

type NodRValidationRemoved struct{}

type NodRValidationItem struct {
    Rules string `json:"rules"`
}

type NodRCommandItem struct {
    Name       string              `json:"name"`
    Validation *NodRValidationItem `json:"validation"`
}

type NodRSlice struct {
    ID      string           `json:"id" chronicle:"key"`
    Name    string           `json:"name"`
    Command *NodRCommandItem `json:"command"`
}

func nodRSlice(
    model readmodels.Model[NodRSlice],
    created events.Type[NodRSliceCreated],
    commandSet events.Type[NodRCommandSet],
    commandCleared events.Type[NodRCommandCleared],
    validationConfigured events.Type[NodRValidationConfigured],
    validationRemoved events.Type[NodRValidationRemoved],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("nested-recursive", model)
    projections.From(builder, created, nil)
    projections.Nested(builder, projections.Path[NodRSlice, *NodRCommandItem]("command"), func(command *projections.Builder[NodRCommandItem]) {
        projections.From(command, commandSet, nil)
        projections.Nested(command, projections.Path[NodRCommandItem, *NodRValidationItem]("validation"), func(validation *projections.Builder[NodRValidationItem]) {
            projections.From(validation, validationConfigured, nil)
        }, projections.ClearWith(validationRemoved))
    }, projections.ClearWith(commandCleared))
    return builder.Build()
}
```
