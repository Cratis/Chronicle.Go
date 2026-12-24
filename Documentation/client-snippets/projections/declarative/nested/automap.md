```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type NestedAutoMapCommandItem struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type NestedAutoMapSliceCreated struct {
    Name string `json:"name"`
}

type NestedAutoMapCommandSet struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type NestedAutoMapCommandUpdated struct {
    Schema string `json:"schema"`
}

type NestedAutoMapCommandCleared struct{}

type NestedAutoMapSlice struct {
    ID      string                    `json:"id" chronicle:"key"`
    Name    string                    `json:"name"`
    Command *NestedAutoMapCommandItem `json:"command"`
}

func nestedAutoMapSlice(
    model readmodels.Model[NestedAutoMapSlice],
    sliceCreated events.Type[NestedAutoMapSliceCreated],
    commandSet events.Type[NestedAutoMapCommandSet],
    commandUpdated events.Type[NestedAutoMapCommandUpdated],
    commandCleared events.Type[NestedAutoMapCommandCleared],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("nested-automap", model)
    projections.From(builder, sliceCreated, nil)
    // The nested scope maps Name and Schema by name; no explicit mapping is needed.
    projections.Nested(builder, projections.Path[NestedAutoMapSlice, *NestedAutoMapCommandItem]("command"), func(nested *projections.Builder[NestedAutoMapCommandItem]) {
        projections.From(nested, commandSet, nil)
        projections.From(nested, commandUpdated, nil)
    }, projections.ClearWith(commandCleared))
    return builder.Build()
}
```
