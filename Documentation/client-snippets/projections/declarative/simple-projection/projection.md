```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecSimpleUserCreated struct {
    Name      string    `json:"name"`
    Email     string    `json:"email"`
    CreatedAt time.Time `json:"createdAt"`
}

type DecSimpleUser struct {
    ID        string    `json:"id" chronicle:"key"`
    Name      string    `json:"name"`
    Email     string    `json:"email"`
    CreatedAt time.Time `json:"createdAt"`
}

func decSimpleUser(
    model readmodels.Model[DecSimpleUser],
    userCreated events.Type[DecSimpleUserCreated],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("simple-projection-projection", model)
    projections.From(builder, userCreated, nil)
    return builder.Build()
}
```
