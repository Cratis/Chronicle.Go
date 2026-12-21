```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecRWJBasicUserCreated struct {
    Name string `json:"name"`
}

type DecRWJBasicUserAddedToGroup struct {
    UserID  string `json:"userID"`
    GroupID string `json:"groupID"`
}

type DecRWJBasicGroupCreated struct {
    Name string `json:"name"`
}

type DecRWJBasicGroupDeleted struct{}

type DecRWJBasicUserGroup struct {
    GroupID  string    `json:"groupID"`
    Name     string    `json:"name"`
    JoinedAt time.Time `json:"joinedAt"`
}

type DecRWJBasicUser struct {
    ID     string                 `json:"id" chronicle:"key"`
    Name   string                 `json:"name"`
    Groups []DecRWJBasicUserGroup `json:"groups"`
}

func decRWJBasicUser(
    model readmodels.Model[DecRWJBasicUser],
    userCreated events.Type[DecRWJBasicUserCreated],
    userAddedToGroup events.Type[DecRWJBasicUserAddedToGroup],
    groupCreated events.Type[DecRWJBasicGroupCreated],
    groupDeleted events.Type[DecRWJBasicGroupDeleted],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("remove-with-join-basic", model)
    projections.From(builder, userCreated, nil)
    projections.Children(builder, projections.Path[DecRWJBasicUser, []DecRWJBasicUserGroup]("groups"), func(child *projections.Builder[DecRWJBasicUserGroup]) {
        projections.From(child, userAddedToGroup, func(from *projections.FromBuilder[DecRWJBasicUserGroup, DecRWJBasicUserAddedToGroup]) {
            projections.Context(from, projections.Path[DecRWJBasicUserGroup, time.Time]("joinedAt"), "occurred")
        }, projections.UsingParentKey(projections.Path[DecRWJBasicUserAddedToGroup, string]("userId")))
        projections.Join(child, groupCreated, projections.Path[DecRWJBasicUserGroup, string]("groupId"), nil)
        child.Configure(projections.RemovedWithJoin(groupDeleted))
    }, projections.IdentifiedBy(projections.Path[DecRWJBasicUserGroup, string]("groupId")))
    return builder.Build()
}
```
