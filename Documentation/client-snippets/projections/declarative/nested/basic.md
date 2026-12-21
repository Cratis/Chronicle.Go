```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type NestedBasicCommandItem struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type NestedBasicSliceCreated struct {
    Name string `json:"name"`
}

type NestedBasicCommandSet struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type NestedBasicCommandCleared struct{}

type NestedBasicSlice struct {
    ID      string                  `json:"id" chronicle:"key"`
    Name    string                  `json:"name"`
    Command *NestedBasicCommandItem `json:"command"`
}

func nestedBasicSlice(
    model readmodels.Model[NestedBasicSlice],
    sliceCreated events.Type[NestedBasicSliceCreated],
    commandSet events.Type[NestedBasicCommandSet],
    commandCleared events.Type[NestedBasicCommandCleared],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("nested-basic", model)
    projections.From(builder, sliceCreated, nil)
    projections.Nested(builder, projections.Path[NestedBasicSlice, *NestedBasicCommandItem]("command"), func(nested *projections.Builder[NestedBasicCommandItem]) {
        projections.From(nested, commandSet, nil)
    }, projections.ClearWith(commandCleared))
    return builder.Build()
}
```
