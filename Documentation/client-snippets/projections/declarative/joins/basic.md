```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecJoinsBUserCreated struct {
    Name  string `json:"name"`
    Email string `json:"email"`
}

type DecJoinsBUserAssignedToGroup struct {
    UserID  string `json:"userId"`
    GroupID string `json:"groupId"`
}

type DecJoinsBGroupCreated struct {
    Name        string `json:"name"`
    Description string `json:"description"`
}

type DecJoinsBGroupRenamed struct {
    NewName string `json:"newName"`
}

type DecJoinsBUser struct {
    ID               string  `json:"id" chronicle:"key"`
    Name             string  `json:"name"`
    Email            string  `json:"email"`
    GroupID          *string `json:"groupId"`
    GroupName        *string `json:"groupName"`
    GroupDescription *string `json:"groupDescription"`
}

func decJoinsBUser(
    model readmodels.Model[DecJoinsBUser],
    userCreated events.Type[DecJoinsBUserCreated],
    userAssignedToGroup events.Type[DecJoinsBUserAssignedToGroup],
    groupCreated events.Type[DecJoinsBGroupCreated],
    groupRenamed events.Type[DecJoinsBGroupRenamed],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("joins-basic", model)
    projections.From(builder, userCreated, nil)
    projections.From(builder, userAssignedToGroup, func(from *projections.FromBuilder[DecJoinsBUser, DecJoinsBUserAssignedToGroup]) {
        projections.EventSourceID(from, projections.Path[DecJoinsBUser, *string]("groupId"))
    },
        projections.UsingKey(projections.Path[DecJoinsBUserAssignedToGroup, string]("userId")))
    groupID := projections.Path[DecJoinsBUser, *string]("groupId")
    projections.Join(builder, groupCreated, groupID, nil)
    projections.Join(builder, groupRenamed, groupID, func(from *projections.FromBuilder[DecJoinsBUser, DecJoinsBGroupRenamed]) {
        projections.MapAs(from, projections.Path[DecJoinsBUser, *string]("groupName"), projections.Path[DecJoinsBGroupRenamed, string]("newName"))
    })
    return builder.Build()
}
```
