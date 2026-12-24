```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type NestedMultiCommandItem struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type NestedMultiValidationConfig struct {
    RuleName string `json:"ruleName"`
}

type NestedMultiSliceCreated struct {
    Name string `json:"name"`
}

type NestedMultiCommandSet struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type NestedMultiCommandCleared struct{}

type NestedMultiValidationConfigured struct {
    RuleName string `json:"ruleName"`
}

type NestedMultiValidationRemoved struct{}

type NestedMultiSlice struct {
    ID         string                       `json:"id" chronicle:"key"`
    Name       string                       `json:"name"`
    Command    *NestedMultiCommandItem      `json:"command"`
    Validation *NestedMultiValidationConfig `json:"validation"`
}

func nestedMultiSlice(
    model readmodels.Model[NestedMultiSlice],
    sliceCreated events.Type[NestedMultiSliceCreated],
    commandSet events.Type[NestedMultiCommandSet],
    commandCleared events.Type[NestedMultiCommandCleared],
    validationConfigured events.Type[NestedMultiValidationConfigured],
    validationRemoved events.Type[NestedMultiValidationRemoved],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("nested-multiple-nested", model)
    projections.From(builder, sliceCreated, nil)
    projections.Nested(builder, projections.Path[NestedMultiSlice, *NestedMultiCommandItem]("command"), func(nested *projections.Builder[NestedMultiCommandItem]) {
        // A later CommandSet recreates Command after it is cleared.
        projections.From(nested, commandSet, nil)
    }, projections.ClearWith(commandCleared))
    projections.Nested(builder, projections.Path[NestedMultiSlice, *NestedMultiValidationConfig]("validation"), func(nested *projections.Builder[NestedMultiValidationConfig]) {
        projections.From(nested, validationConfigured, nil)
    }, projections.ClearWith(validationRemoved))
    return builder.Build()
}
```
