```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type ChildBasicGroupCreated struct {
    Name string `json:"name"`
}

type ChildBasicUserAdded struct {
    UserID string `json:"userId"`
    Role   string `json:"role"`
}

type ChildBasicUserRemoved struct {
    UserID string `json:"userId"`
}

type ChildBasicGroupMember struct {
    UserID string `json:"userId"`
    Role   string `json:"role"`
}

type ChildBasicGroup struct {
    ID      string `json:"id" chronicle:"key"`
    Name    string `json:"name"`
    Members []ChildBasicGroupMember `json:"members"`
}

func childBasicGroup(
    model readmodels.Model[ChildBasicGroup],
    created events.Type[ChildBasicGroupCreated],
    added events.Type[ChildBasicUserAdded],
    removed events.Type[ChildBasicUserRemoved],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("child-basic", model)
    projections.From(builder, created, nil)
    projections.Children(builder, projections.Path[ChildBasicGroup, []ChildBasicGroupMember]("members"), func(child *projections.Builder[ChildBasicGroupMember]) {
        projections.From(child, added, nil,
            projections.UsingKey(projections.Path[ChildBasicUserAdded, string]("userId")))

        child.Configure(projections.RemovedWith(removed, projections.UsingKey(projections.Path[ChildBasicUserRemoved, string]("userId"))))
    }, projections.IdentifiedBy(projections.Path[ChildBasicGroupMember, string]("userId")))
    return builder.Build()
}
```
