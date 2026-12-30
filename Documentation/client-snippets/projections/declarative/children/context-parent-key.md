```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type ChildContextParentKeyGroupCreated struct {
    Name string `json:"name"`
}

type ChildContextParentKeyUserAdded struct {
    UserID string `json:"userId"`
    Role   string `json:"role"`
}

type ChildContextParentKeyGroupMember struct {
    UserID string `json:"userId"`
    Role   string `json:"role"`
}

type ChildContextParentKeyGroup struct {
    ID      string `json:"id" chronicle:"key"`
    Name    string `json:"name"`
    Members []ChildContextParentKeyGroupMember `json:"members"`
}

func childContextParentKeyGroup(
    model readmodels.Model[ChildContextParentKeyGroup],
    created events.Type[ChildContextParentKeyGroupCreated],
    added events.Type[ChildContextParentKeyUserAdded],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("child-context-parent-key", model)
    projections.From(builder, created, nil)
    projections.Children(builder, projections.Path[ChildContextParentKeyGroup, []ChildContextParentKeyGroupMember]("members"), func(child *projections.Builder[ChildContextParentKeyGroupMember]) {
        projections.From(child, added, nil,
            projections.UsingKey(projections.Path[ChildContextParentKeyUserAdded, string]("userId")),
            projections.UsingParentKeyFromContext("eventSourceId"))

    }, projections.IdentifiedBy(projections.Path[ChildContextParentKeyGroupMember, string]("userId")))
    return builder.Build()
}
```
