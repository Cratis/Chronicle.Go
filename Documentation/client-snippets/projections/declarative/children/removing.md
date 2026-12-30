```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type ChildRemovingGroupCreated struct {
    Name string `json:"name"`
}

type ChildRemovingUserAdded struct {
    UserID string `json:"userId"`
    Role   string `json:"role"`
}

type ChildRemovingUserRemoved struct {
    UserID string `json:"userId"`
}

type ChildRemovingGroupMember struct {
    UserID string `json:"userId"`
    Role   string `json:"role"`
}

type ChildRemovingGroup struct {
    ID      string `json:"id" chronicle:"key"`
    Name    string `json:"name"`
    Members []ChildRemovingGroupMember `json:"members"`
}

func childRemovingGroup(
    model readmodels.Model[ChildRemovingGroup],
    created events.Type[ChildRemovingGroupCreated],
    added events.Type[ChildRemovingUserAdded],
    removed events.Type[ChildRemovingUserRemoved],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("child-removing", model)
    projections.From(builder, created, nil)
    projections.Children(builder, projections.Path[ChildRemovingGroup, []ChildRemovingGroupMember]("members"), func(child *projections.Builder[ChildRemovingGroupMember]) {
        projections.From(child, added, nil,
            projections.UsingKey(projections.Path[ChildRemovingUserAdded, string]("userId")))

        child.Configure(projections.RemovedWith(removed, projections.UsingKey(projections.Path[ChildRemovingUserRemoved, string]("userId"))))
    }, projections.IdentifiedBy(projections.Path[ChildRemovingGroupMember, string]("userId")))
    return builder.Build()
}
```
