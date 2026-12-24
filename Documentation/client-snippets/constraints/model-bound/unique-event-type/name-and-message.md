```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type CmE2UserRegistered struct {
    Email       string `json:"email"`
    DisplayName string `json:"displayName"`
}

func registerCmE2(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[CmE2UserRegistered](registry, events.WithID("cm-e2-user-registered"), events.WithUnique(events.Unique{Name: "UniqueUser", Message: "A user with this identity has already been registered."}))
    return err
}
```
