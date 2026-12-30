```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecRWJUGUserRegistered struct {
    Username string `json:"username"`
    Email    string `json:"email"`
}

type DecRWJUGUserJoinedGroup struct {
    UserID  string `json:"userId"`
    GroupID string `json:"groupId"`
    Role    string `json:"role"`
}

type DecRWJUGUserLeftGroup struct {
    UserID  string `json:"userId"`
    GroupID string `json:"groupId"`
}

type DecRWJUGGroupCreated struct {
    GroupName string `json:"groupName"`
    GroupType string `json:"groupType"`
}

type DecRWJUGGroupDisbanded struct{}

type DecRWJUGGroupMembership struct {
    GroupID   string    `json:"groupId"`
    GroupName string    `json:"groupName"`
    GroupType string    `json:"groupType"`
    JoinedAt  time.Time `json:"joinedAt"`
    Role      string    `json:"role"`
}

type DecRWJUGUserProfile struct {
    ID           string                    `json:"id" chronicle:"key"`
    UserID       string                    `json:"userId"`
    Username     string                    `json:"username"`
    Email        string                    `json:"email"`
    RegisteredAt time.Time                 `json:"registeredAt"`
    Memberships  []DecRWJUGGroupMembership `json:"memberships"`
}

func decRWJUGUserProfile(
    model readmodels.Model[DecRWJUGUserProfile],
    userRegistered events.Type[DecRWJUGUserRegistered],
    userJoinedGroup events.Type[DecRWJUGUserJoinedGroup],
    userLeftGroup events.Type[DecRWJUGUserLeftGroup],
    groupCreated events.Type[DecRWJUGGroupCreated],
    groupDisbanded events.Type[DecRWJUGGroupDisbanded],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("remove-with-join-user-groups", model)
    projections.From(builder, userRegistered, func(from *projections.FromBuilder[DecRWJUGUserProfile, DecRWJUGUserRegistered]) {
        projections.EventSourceID(from, projections.Path[DecRWJUGUserProfile, string]("userId"))
        projections.Context(from, projections.Path[DecRWJUGUserProfile, time.Time]("registeredAt"), "occurred")
    })
    projections.Children(builder, projections.Path[DecRWJUGUserProfile, []DecRWJUGGroupMembership]("memberships"), func(child *projections.Builder[DecRWJUGGroupMembership]) {
        projections.From(child, userJoinedGroup, func(from *projections.FromBuilder[DecRWJUGGroupMembership, DecRWJUGUserJoinedGroup]) {
            projections.Context(from, projections.Path[DecRWJUGGroupMembership, time.Time]("joinedAt"), "occurred")
        },
            projections.UsingParentKey(projections.Path[DecRWJUGUserJoinedGroup, string]("userId")),
            projections.UsingKey(projections.Path[DecRWJUGUserJoinedGroup, string]("groupId")))
        projections.Join(child, groupCreated, projections.Path[DecRWJUGGroupMembership, string]("groupId"), nil)
        child.Configure(
            projections.RemovedWith(userLeftGroup,
                projections.UsingParentKey(projections.Path[DecRWJUGUserLeftGroup, string]("userId")),
                projections.UsingKey(projections.Path[DecRWJUGUserLeftGroup, string]("groupId"))),
            projections.RemovedWithJoin(groupDisbanded))
    }, projections.IdentifiedBy(projections.Path[DecRWJUGGroupMembership, string]("groupId")))
    return builder.Build()
}
```
