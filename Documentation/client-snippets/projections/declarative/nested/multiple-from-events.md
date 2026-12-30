```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type NestedUpdatesSliceCreated struct {
    Name string `json:"name"`
}

type NestedUpdatesCommandSet struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type NestedUpdatesCommandRenamed struct {
    NewName string `json:"newName"`
}

type NestedUpdatesCommandSchemaUpdated struct {
    UpdatedSchema string `json:"updatedSchema"`
}

type NestedUpdatesCommandCleared struct{}

type NestedUpdatesCommand struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type NestedUpdatesSlice struct {
    ID      string                `json:"id" chronicle:"key"`
    Name    string                `json:"name"`
    Command *NestedUpdatesCommand `json:"command"`
}

func nestedUpdatesSlice(
    model readmodels.Model[NestedUpdatesSlice],
    created events.Type[NestedUpdatesSliceCreated],
    set events.Type[NestedUpdatesCommandSet],
    renamed events.Type[NestedUpdatesCommandRenamed],
    schemaUpdated events.Type[NestedUpdatesCommandSchemaUpdated],
    cleared events.Type[NestedUpdatesCommandCleared],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("nested-updates-slice", model)
    projections.From(builder, created, nil)
    projections.Nested(builder, projections.Path[NestedUpdatesSlice, *NestedUpdatesCommand]("command"), func(nested *projections.Builder[NestedUpdatesCommand]) {
        projections.From(nested, set, nil)
        projections.From(nested, renamed, func(from *projections.FromBuilder[NestedUpdatesCommand, NestedUpdatesCommandRenamed]) {
            projections.Map(from, projections.Path[NestedUpdatesCommand, string]("name"), projections.Path[NestedUpdatesCommandRenamed, string]("newName"))
        })
        projections.From(nested, schemaUpdated, func(from *projections.FromBuilder[NestedUpdatesCommand, NestedUpdatesCommandSchemaUpdated]) {
            projections.Map(from, projections.Path[NestedUpdatesCommand, string]("schema"), projections.Path[NestedUpdatesCommandSchemaUpdated, string]("updatedSchema"))
        })
    }, projections.ClearWith(cleared))
    return builder.Build()
}
```
