```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type DecRemoveWithJoinUserRegistered struct {
    Username string `json:"username"`
    Email    string `json:"email"`
}

type DecRemoveWithJoinUserJoinedGroup struct {
    UserID  string `json:"userId"`
    GroupID string `json:"groupId"`
    Role    string `json:"role"`
}

type DecRemoveWithJoinUserLeftGroup struct {
    UserID  string `json:"userId"`
    GroupID string `json:"groupId"`
}

type DecRemoveWithJoinGroupCreated struct {
    GroupName string `json:"groupName"`
    GroupType string `json:"groupType"`
}

type DecRemoveWithJoinGroupDisbanded struct{}

func registerDecRemoveWithJoinEvents(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[DecRemoveWithJoinUserRegistered](registry, events.WithID("dec-remove-with-join-user-registered")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[DecRemoveWithJoinUserJoinedGroup](registry, events.WithID("dec-remove-with-join-user-joined-group")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[DecRemoveWithJoinUserLeftGroup](registry, events.WithID("dec-remove-with-join-user-left-group")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[DecRemoveWithJoinGroupCreated](registry, events.WithID("dec-remove-with-join-group-created")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[DecRemoveWithJoinGroupDisbanded](registry, events.WithID("dec-remove-with-join-group-disbanded"))
    return err
}
```
