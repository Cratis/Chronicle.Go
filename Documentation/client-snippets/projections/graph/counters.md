```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/graphs"
)

type GrCtPersonRegistered struct {
    PersonID string `json:"personId"`
    Name     string `json:"name"`
}

type GrCtPersonRemoved struct {
    PersonID string `json:"personId"`
}

type GrCtGroupCreated struct {
    GroupID string `json:"groupId"`
    Title   string `json:"title"`
}

type GrCtMemberAdded struct {
    PersonID string `json:"personId"`
    GroupID  string `json:"groupId"`
}

type GrCtMemberRemoved struct {
    PersonID string `json:"personId"`
    GroupID  string `json:"groupId"`
}

type GrCtPerson struct {
    ID   string `json:"id" chronicle:"key"`
    Name string `json:"name"`
}

type GrCtGroup struct {
    ID          string `json:"id" chronicle:"key"`
    Title       string `json:"title"`
    MemberCount int32  `json:"memberCount"`
}

type GrCtMemberOf struct{}

func grCtGraph(
    registered events.Type[GrCtPersonRegistered],
    removed events.Type[GrCtPersonRemoved],
    created events.Type[GrCtGroupCreated],
    added events.Type[GrCtMemberAdded],
    left events.Type[GrCtMemberRemoved],
) (graphs.Declaration, error) {
    person := graphs.NewNode[GrCtPerson]().From(registered, graphs.UsingKey("personId"))
    group := graphs.NewNode[GrCtGroup]().
        From(created, graphs.UsingKey("groupId")).
        From(added, graphs.UsingKey("groupId"), graphs.Increment("memberCount")).
        From(left, graphs.UsingKey("groupId"), graphs.Decrement("memberCount"))
    memberOf := graphs.NewEdge[GrCtMemberOf](person, group).Named("MEMBER_OF").
        From(added, graphs.UsingSourceKey("personId"), graphs.UsingTargetKey("groupId")).
        RemovedWith(left, graphs.UsingSourceKey("personId"), graphs.UsingTargetKey("groupId"))
    _ = removed
    return graphs.New("Organization", person, group, memberOf).Build()
}
```
