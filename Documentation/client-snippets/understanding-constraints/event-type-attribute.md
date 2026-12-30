```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type UcEtUserRegisteredOnce struct {
    Email       string `json:"email"`
    DisplayName string `json:"displayName"`
}

func registerUcEt(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[UcEtUserRegisteredOnce](registry, events.WithID("uc-et-user-registered-once"), events.WithUnique(events.Unique{}))
    return err
}
```
