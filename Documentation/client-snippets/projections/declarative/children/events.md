```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type ChildEventsGroupCreated struct {
    Name        string `json:"name"`
    Description string `json:"description"`
}

type ChildEventsUserAddedToGroup struct {
    UserID string `json:"userId"`
    Role   string `json:"role"`
}

type ChildEventsUserRoleChanged struct {
    UserID string `json:"userId"`
    Role   string `json:"role"`
}

type ChildEventsUserRemovedFromGroup struct {
    UserID string `json:"userId"`
}

func registerChildEvents(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[ChildEventsGroupCreated](registry, events.WithID("child-events-group-created")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[ChildEventsUserAddedToGroup](registry, events.WithID("child-events-user-added-to-group")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[ChildEventsUserRoleChanged](registry, events.WithID("child-events-user-role-changed")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[ChildEventsUserRemovedFromGroup](registry, events.WithID("child-events-user-removed-from-group"))
    return err
}
```
