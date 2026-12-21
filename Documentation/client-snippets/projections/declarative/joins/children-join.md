```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecJoinsChildMemberAssignedToProject struct {
    ProjectID string `json:"projectId"`
    MemberID  string `json:"memberId"`
}

type DecJoinsChildMemberRegistered struct {
    Name string `json:"name"`
}

type DecJoinsChildProjectMember struct {
    MemberID string  `json:"memberId"`
    Name     *string `json:"name"`
}

type DecJoinsChildProjectBoard struct {
    ID      string                    `json:"id" chronicle:"key"`
    Members []DecJoinsChildProjectMember `json:"members"`
}

func decJoinsChildProjectBoard(
    model readmodels.Model[DecJoinsChildProjectBoard],
    assigned events.Type[DecJoinsChildMemberAssignedToProject],
    registered events.Type[DecJoinsChildMemberRegistered],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("joins-children-join", model)
    projections.Children(builder, projections.Path[DecJoinsChildProjectBoard, []DecJoinsChildProjectMember]("members"), func(members *projections.Builder[DecJoinsChildProjectMember]) {
        projections.From(members, assigned, nil,
            projections.UsingParentKey(projections.Path[DecJoinsChildMemberAssignedToProject, string]("projectId")),
            projections.UsingKey(projections.Path[DecJoinsChildMemberAssignedToProject, string]("memberId")))
        projections.Join(members, registered, projections.Path[DecJoinsChildProjectMember, string]("memberId"), nil)
    }, projections.IdentifiedBy(projections.Path[DecJoinsChildProjectMember, string]("memberId")))
    return builder.Build()
}
```
