```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DeclAllUserCreated struct {
    Name  string `json:"name"`
    Email string `json:"email"`
}

type DeclAllUserEmailChanged struct {
    Email string `json:"email"`
}

type DeclAllUserProfile struct {
    ID          string    `json:"id" chronicle:"key"`
    Name        string    `json:"name"`
    Email       string    `json:"email"`
    LastUpdated time.Time `json:"lastUpdated"`
}

func declAllUserProfile(
    model readmodels.Model[DeclAllUserProfile],
    userCreated events.Type[DeclAllUserCreated],
    userEmailChanged events.Type[DeclAllUserEmailChanged],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("basic-declall", model)
    projections.From(builder, userCreated, nil)
    projections.From(builder, userEmailChanged, nil)
    projections.All(builder, func(every *projections.EveryBuilder[DeclAllUserProfile]) {
        projections.EveryContext(every, projections.Path[DeclAllUserProfile, time.Time]("lastUpdated"), "occurred")
    })
    return builder.Build()
}
```
