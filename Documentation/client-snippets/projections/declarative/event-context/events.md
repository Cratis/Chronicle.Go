```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type DecEventContextUserLoggedIn struct {
    Username string `json:"username"`
}

type DecEventContextUserPerformedAction struct {
    UserID     string `json:"userId"`
    ActionType string `json:"actionType"`
}

func registerDecEventContextEvents(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[DecEventContextUserLoggedIn](registry, events.WithID("dec-event-context-user-logged-in")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[DecEventContextUserPerformedAction](registry, events.WithID("dec-event-context-user-performed-action"))
    return err
}
```
