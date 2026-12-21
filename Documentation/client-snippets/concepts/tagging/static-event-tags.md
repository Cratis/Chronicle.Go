```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type TaggingUserLoggedIn struct {
    UserID     string    `json:"userId"`
    LoggedInAt time.Time `json:"loggedInAt"`
}

type TaggingUserPasswordChanged struct {
    UserID    string    `json:"userId"`
    ChangedAt time.Time `json:"changedAt"`
}

func registerTaggedEvents(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[TaggingUserLoggedIn](registry, events.WithID("tagging-user-logged-in"),
        events.WithTags("analytics", "user-action")); err != nil {
        return err
    }
    // Several tags, one option call or several, merge into one list.
    _, err := chronicle.RegisterEvent[TaggingUserPasswordChanged](registry, events.WithID("tagging-user-password-changed"),
        events.WithTags("security", "audit"))
    return err
}
```
