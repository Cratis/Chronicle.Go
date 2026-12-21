```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DeclEveryMultiUserChanged struct {
    Name string `json:"name"`
}

type DeclEveryMultiUserAudit struct {
    ID          string    `json:"id" chronicle:"key"`
    Name        string    `json:"name"`
    LastUpdated time.Time `json:"lastUpdated"`
    ModifiedBy  string    `json:"modifiedBy"`
}

func declEveryMultiUserAudit(
    model readmodels.Model[DeclEveryMultiUserAudit],
    userChanged events.Type[DeclEveryMultiUserChanged],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("multiple-declarations-decleverymulti", model)
    projections.From(builder, userChanged, nil)
    projections.Every(builder, func(every *projections.EveryBuilder[DeclEveryMultiUserAudit]) {
        projections.EveryContext(every, projections.Path[DeclEveryMultiUserAudit, time.Time]("lastUpdated"), "occurred")
    })
    projections.Every(builder, func(every *projections.EveryBuilder[DeclEveryMultiUserAudit]) {
        projections.EveryCausedBy(every, projections.Path[DeclEveryMultiUserAudit, string]("modifiedBy"), projections.CausedByName)
    })
    return builder.Build()
}
```
