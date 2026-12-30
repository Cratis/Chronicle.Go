```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecPassivePUserCreated struct {
    Name  string `json:"name"`
    Email string `json:"email"`
}

type DecPassivePUserUpdated struct {
    Name  string `json:"name"`
    Email string `json:"email"`
}

type DecPassivePUserSummary struct {
    ID          string    `json:"id" chronicle:"key"`
    Name        string    `json:"name"`
    Email       string    `json:"email"`
    LoginCount  int32     `json:"loginCount"`
    LastLoginAt time.Time `json:"lastLoginAt"`
}

func decPassivePUserSummary(
    model readmodels.Model[DecPassivePUserSummary],
    userCreated events.Type[DecPassivePUserCreated],
    userUpdated events.Type[DecPassivePUserUpdated],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("passive-projection", model,
        projections.Passive())
    projections.From(builder, userCreated, nil)
    projections.From(builder, userUpdated, nil)
    return builder.Build()
}
```
