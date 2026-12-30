```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type ChildDefaultParentKeyGroupCreated struct {
    Name string `json:"name"`
}

type ChildDefaultParentKeyUserAdded struct {
    UserID string `json:"userId"`
    Role   string `json:"role"`
}

type ChildDefaultParentKeyGroupMember struct {
    UserID string `json:"userId"`
    Role   string `json:"role"`
}

type ChildDefaultParentKeyGroup struct {
    ID      string `json:"id" chronicle:"key"`
    Name    string `json:"name"`
    Members []ChildDefaultParentKeyGroupMember `json:"members"`
}

func childDefaultParentKeyGroup(
    model readmodels.Model[ChildDefaultParentKeyGroup],
    created events.Type[ChildDefaultParentKeyGroupCreated],
    added events.Type[ChildDefaultParentKeyUserAdded],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("child-default-parent-key", model)
    projections.From(builder, created, nil)
    projections.Children(builder, projections.Path[ChildDefaultParentKeyGroup, []ChildDefaultParentKeyGroupMember]("members"), func(child *projections.Builder[ChildDefaultParentKeyGroupMember]) {
        projections.From(child, added, nil,
            projections.UsingKey(projections.Path[ChildDefaultParentKeyUserAdded, string]("userId")))

    }, projections.IdentifiedBy(projections.Path[ChildDefaultParentKeyGroupMember, string]("userId")))
    return builder.Build()
}
```
