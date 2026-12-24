```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type DecPassiveUserCreated struct {
    Name  string `json:"name"`
    Email string `json:"email"`
}

type DecPassiveUserUpdated struct {
    Name  string `json:"name"`
    Email string `json:"email"`
}

type DecPassiveUserLoggedIn struct {
    LoginTime time.Time `json:"loginTime"`
}

func registerPassiveEvents(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[DecPassiveUserCreated](registry, events.WithID("dec-passive-user-created")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[DecPassiveUserUpdated](registry, events.WithID("dec-passive-user-updated")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[DecPassiveUserLoggedIn](registry, events.WithID("dec-passive-user-logged-in"))
    return err
}
```
