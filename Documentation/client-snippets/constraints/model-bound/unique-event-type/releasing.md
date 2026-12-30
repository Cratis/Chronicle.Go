```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type CmE3UserRegistered struct {
    Email string `json:"email"`
}

type CmE3UserRemoved struct {
    UserID string `json:"userId"`
}

func registerCmE3(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[CmE3UserRegistered](registry, events.WithID("cm-e3-user-registered"), events.WithUnique(events.Unique{Name: "UniqueUser"})); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[CmE3UserRemoved](registry, events.WithID("cm-e3-user-removed"), events.WithRemoveConstraints("UniqueUser"))
    return err
}
```
