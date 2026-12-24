```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type ChildEventParentKeyGroupCreated struct {
    Name string `json:"name"`
}

type ChildEventParentKeyUserAdded struct {
    GroupID string `json:"groupId"`
    UserID string `json:"userId"`
    Role   string `json:"role"`
}

type ChildEventParentKeyGroupMember struct {
    UserID string `json:"userId"`
    Role   string `json:"role"`
}

type ChildEventParentKeyGroup struct {
    ID      string `json:"id" chronicle:"key"`
    Name    string `json:"name"`
    Members []ChildEventParentKeyGroupMember `json:"members"`
}

func childEventParentKeyGroup(
    model readmodels.Model[ChildEventParentKeyGroup],
    created events.Type[ChildEventParentKeyGroupCreated],
    added events.Type[ChildEventParentKeyUserAdded],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("child-event-parent-key", model)
    projections.From(builder, created, nil)
    projections.Children(builder, projections.Path[ChildEventParentKeyGroup, []ChildEventParentKeyGroupMember]("members"), func(child *projections.Builder[ChildEventParentKeyGroupMember]) {
        projections.From(child, added, nil,
            projections.UsingKey(projections.Path[ChildEventParentKeyUserAdded, string]("userId")),
            projections.UsingParentKey(projections.Path[ChildEventParentKeyUserAdded, string]("groupId")))

    }, projections.IdentifiedBy(projections.Path[ChildEventParentKeyGroupMember, string]("userId")))
    return builder.Build()
}
```
