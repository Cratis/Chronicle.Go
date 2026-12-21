```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type CmU9UserRegistered struct {
    Email    string `json:"email" chronicle:"unique(name=\"UniqueEmail\")"`
    Username string `json:"username" chronicle:"unique(name=\"UniqueUsername\")"`
}

type CmU9UserRemoved struct {
    UserID string `json:"userId"`
}

func registerCmU9(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[CmU9UserRegistered](registry, events.WithID("cm-u9-user-registered")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[CmU9UserRemoved](registry, events.WithID("cm-u9-user-removed"), events.WithRemoveConstraints("UniqueEmail", "UniqueUsername"))
    return err
}
```
