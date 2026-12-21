```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type CmE1UserRegistered struct {
    Email       string `json:"email"`
    DisplayName string `json:"displayName"`
}

func registerCmE1(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[CmE1UserRegistered](registry, events.WithID("cm-e1-user-registered"), events.WithUnique(events.Unique{}))
    return err
}
```
