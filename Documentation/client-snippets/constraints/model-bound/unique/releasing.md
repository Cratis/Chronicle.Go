```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type CmU7UserRegistered struct {
    Email string `json:"email" chronicle:"unique(name=\"UniqueEmail\")"`
}

type CmU7UserRemoved struct {
    UserID string `json:"userId"`
}

func registerCmU7(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[CmU7UserRegistered](registry, events.WithID("cm-u7-user-registered")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[CmU7UserRemoved](registry, events.WithID("cm-u7-user-removed"), events.WithRemoveConstraints("UniqueEmail"))
    return err
}
```
