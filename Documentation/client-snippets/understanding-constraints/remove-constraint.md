```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type UcRcUserRegistered struct {
    Email string `json:"email" chronicle:"unique(name=\"UniqueEmail\")"`
}

type UcRcUserRemoved struct {
    UserID string `json:"userId"`
}

func registerUcRc(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[UcRcUserRegistered](registry, events.WithID("uc-rc-user-registered")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[UcRcUserRemoved](registry, events.WithID("uc-rc-user-removed"), events.WithRemoveConstraints("UniqueEmail"))
    return err
}
```
