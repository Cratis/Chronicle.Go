```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type UcPaUserRegistered struct {
    Email       string `json:"email" chronicle:"unique(name=\"UniqueEmail\")"`
    DisplayName string `json:"displayName"`
}

func registerUcPa(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[UcPaUserRegistered](registry, events.WithID("uc-pa-user-registered"))
    return err
}
```
