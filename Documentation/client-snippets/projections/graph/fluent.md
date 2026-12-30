```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/graphs"
)

type GrFlPersonRegistered struct {
    PersonID string `json:"personId"`
    Name     string `json:"name"`
}

type GrFlPersonRemoved struct {
    PersonID string `json:"personId"`
}

type GrFlGroupCreated struct {
    GroupID string `json:"groupId"`
    Title   string `json:"title"`
}

type GrFlMemberAdded struct {
    PersonID string `json:"personId"`
    GroupID  string `json:"groupId"`
}

type GrFlMemberRemoved struct {
    PersonID string `json:"personId"`
    GroupID  string `json:"groupId"`
}

type GrFlPerson struct {
    ID   string `json:"id" chronicle:"key"`
    Name string `json:"name"`
}

type GrFlGroup struct {
    ID    string `json:"id" chronicle:"key"`
    Title string `json:"title"`
}

type GrFlMemberOf struct {
    Since time.Time `json:"since"`
}

func grFlGraph(
    registered events.Type[GrFlPersonRegistered],
    removed events.Type[GrFlPersonRemoved],
    created events.Type[GrFlGroupCreated],
    added events.Type[GrFlMemberAdded],
    left events.Type[GrFlMemberRemoved],
) (graphs.Declaration, error) {
    person := graphs.NewNode[GrFlPerson]().
        From(registered, graphs.UsingKey("personId")).
        RemovedWith(removed, graphs.UsingKey("personId"), graphs.Detach())
    group := graphs.NewNode[GrFlGroup]().
        From(created, graphs.UsingKey("groupId"))
    memberOf := graphs.NewEdge[GrFlMemberOf](person, group).
        Named("MEMBER_OF").
        From(added,
            graphs.UsingSourceKey("personId"),
            graphs.UsingTargetKey("groupId"),
            graphs.SetFromContext("since", "occurred")).
        RemovedWith(left, graphs.UsingSourceKey("personId"), graphs.UsingTargetKey("groupId"))
    return graphs.New("Organization", person, group, memberOf).Build()
}
```
