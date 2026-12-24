```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecECUserLoggedIn struct {
    Username string `json:"username"`
}

type DecECUserPerformedAction struct {
    UserID     string `json:"userId"`
    ActionType string `json:"actionType"`
}

type DecECUserActivity struct {
    ID           string    `json:"id" chronicle:"key"`
    UserID       string    `json:"userId"`
    LastLogin    time.Time `json:"lastLogin"`
    LastActivity time.Time `json:"lastActivity"`
}

func decECUserActivity(
    model readmodels.Model[DecECUserActivity],
    userLoggedIn events.Type[DecECUserLoggedIn],
    userPerformedAction events.Type[DecECUserPerformedAction],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("event-context-basic", model)
    projections.From(builder, userLoggedIn, func(from *projections.FromBuilder[DecECUserActivity, DecECUserLoggedIn]) {
        projections.EventSourceID(from, projections.Path[DecECUserActivity, string]("userId"))
        projections.Context(from, projections.Path[DecECUserActivity, time.Time]("lastLogin"), "occurred")
    })
    projections.From(builder, userPerformedAction, func(from *projections.FromBuilder[DecECUserActivity, DecECUserPerformedAction]) {
        projections.EventSourceID(from, projections.Path[DecECUserActivity, string]("userId"))
        projections.Context(from, projections.Path[DecECUserActivity, time.Time]("lastActivity"), "occurred")
    })
    return builder.Build()
}
```
