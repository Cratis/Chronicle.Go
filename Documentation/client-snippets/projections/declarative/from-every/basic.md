```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DeclEveryUserCreated struct {
    Name  string `json:"name"`
    Email string `json:"email"`
}

type DeclEveryUserEmailChanged struct {
    Email string `json:"email"`
}

type DeclEveryUserProfile struct {
    ID          string    `json:"id" chronicle:"key"`
    Name        string    `json:"name"`
    Email       string    `json:"email"`
    LastUpdated time.Time `json:"lastUpdated"`
}

func declEveryUserProfile(
    model readmodels.Model[DeclEveryUserProfile],
    userCreated events.Type[DeclEveryUserCreated],
    userEmailChanged events.Type[DeclEveryUserEmailChanged],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("basic-declevery", model)
    projections.From(builder, userCreated, nil)
    projections.From(builder, userEmailChanged, nil)
    projections.Every(builder, func(every *projections.EveryBuilder[DeclEveryUserProfile]) {
        projections.EveryContext(every, projections.Path[DeclEveryUserProfile, time.Time]("lastUpdated"), "occurred")
    })
    return builder.Build()
}
```
