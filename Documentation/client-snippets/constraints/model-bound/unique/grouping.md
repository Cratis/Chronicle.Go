```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type CmU3UserRegistered struct {
    Email       string `json:"email" chronicle:"unique(name=\"UniqueEmail\")"`
    DisplayName string `json:"displayName"`
}

type CmU3UserEmailChanged struct {
    NewEmail string `json:"newEmail" chronicle:"unique(name=\"UniqueEmail\")"`
}

func registerCmU3(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[CmU3UserRegistered](registry, events.WithID("cm-u3-user-registered")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[CmU3UserEmailChanged](registry, events.WithID("cm-u3-user-email-changed"))
    return err
}
```
