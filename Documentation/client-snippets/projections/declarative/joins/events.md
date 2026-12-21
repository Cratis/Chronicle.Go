```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type DecJoinsUserCreated struct {
    Name  string `json:"name"`
    Email string `json:"email"`
}

type DecJoinsUserAssignedToGroup struct {
    UserID  string `json:"userID"`
    GroupID string `json:"groupID"`
}

type DecJoinsGroupCreated struct {
    Name        string `json:"name"`
    Description string `json:"description"`
}

type DecJoinsGroupRenamed struct {
    NewName string `json:"newName"`
}

func registerDecJoinsEvents(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[DecJoinsUserCreated](registry, events.WithID("dec-joins-user-created")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[DecJoinsUserAssignedToGroup](registry, events.WithID("dec-joins-user-assigned-to-group")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[DecJoinsGroupCreated](registry, events.WithID("dec-joins-group-created")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[DecJoinsGroupRenamed](registry, events.WithID("dec-joins-group-renamed"))
    return err
}
```
