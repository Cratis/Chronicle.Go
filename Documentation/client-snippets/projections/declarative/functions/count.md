```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecFunctionsUserLoggedIn struct {
    Username string `json:"username"`
}

type DecFunctionsUserPerformedAction struct {
    Username   string `json:"username"`
    ActionType string `json:"actionType"`
}

type DecFunctionsUserActivity struct {
    ID          string `json:"id" chronicle:"key"`
    Username    string `json:"username"`
    LoginCount  int32  `json:"loginCount"`
    ActionCount int32  `json:"actionCount"`
}

func decFunctionsUserActivity(
    model readmodels.Model[DecFunctionsUserActivity],
    userLoggedIn events.Type[DecFunctionsUserLoggedIn],
    userPerformedAction events.Type[DecFunctionsUserPerformedAction],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("functions-count", model)
    projections.From(builder, userLoggedIn, func(from *projections.FromBuilder[DecFunctionsUserActivity, DecFunctionsUserLoggedIn]) {
        projections.Count(from, projections.Path[DecFunctionsUserActivity, int32]("loginCount"))
    })
    projections.From(builder, userPerformedAction, func(from *projections.FromBuilder[DecFunctionsUserActivity, DecFunctionsUserPerformedAction]) {
        projections.Count(from, projections.Path[DecFunctionsUserActivity, int32]("actionCount"))
    })
    return builder.Build()
}
```
