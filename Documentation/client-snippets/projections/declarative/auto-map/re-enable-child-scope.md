```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type AutoMapTeamFormed struct {
    TeamName string `json:"teamName"`
}

type AutoMapMemberJoinedTeam struct {
    MemberID    string `json:"memberId"`
    DisplayName string `json:"displayName"`
}

type AutoMapTeamMember struct {
    MemberID    string `json:"memberId"`
    DisplayName string `json:"displayName"`
}

type AutoMapTeam struct {
    ID        string              `json:"id" chronicle:"key"`
    Name      string              `json:"name"`
    CreatedAt time.Time           `json:"createdAt"`
    Members   []AutoMapTeamMember `json:"members"`
}

func autoMapTeam(model readmodels.Model[AutoMapTeam], formed events.Type[AutoMapTeamFormed], joined events.Type[AutoMapMemberJoinedTeam]) (projections.Declaration, error) {
    builder := projections.NewBuilder("auto-map-team", model, projections.NoAutoMap())
    projections.From(builder, formed, func(from *projections.FromBuilder[AutoMapTeam, AutoMapTeamFormed]) {
        projections.Map(from, projections.Path[AutoMapTeam, string]("name"), projections.Path[AutoMapTeamFormed, string]("teamName"))
        projections.Context(from, projections.Path[AutoMapTeam, time.Time]("createdAt"), "occurred")
    })
    projections.Children(builder, projections.Path[AutoMapTeam, []AutoMapTeamMember]("members"), func(members *projections.Builder[AutoMapTeamMember]) {
        members.Configure(projections.AutoMap())
        projections.From(members, joined, nil, projections.UsingKey(projections.Path[AutoMapMemberJoinedTeam, string]("memberId")))
    }, projections.IdentifiedBy(projections.Path[AutoMapTeamMember, string]("memberId")))
    return builder.Build()
}
```
