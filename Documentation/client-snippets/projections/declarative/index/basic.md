```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecIndexUserRegistered struct {
    Name         string    `json:"name"`
    Email        string    `json:"email"`
    RegisteredAt time.Time `json:"registeredAt"`
}

type DecIndexUserProfile struct {
    ID           string    `json:"id" chronicle:"key"`
    Name         string    `json:"name"`
    Email        string    `json:"email"`
    RegisteredAt time.Time `json:"registeredAt"`
}

func decIndexUserProfile(
    model readmodels.Model[DecIndexUserProfile],
    userRegistered events.Type[DecIndexUserRegistered],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("index-basic", model)
    projections.From(builder, userRegistered, nil)
    return builder.Build()
}
```
