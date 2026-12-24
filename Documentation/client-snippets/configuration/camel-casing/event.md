```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type CamelCasingUserRegistered struct {
    FirstName        string    `json:"firstName"`
    LastName         string    `json:"lastName"`
    EmailAddress     string    `json:"emailAddress"`
    RegistrationDate time.Time `json:"registrationDate"`
}

func registerCamelCasingUserRegistered(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[CamelCasingUserRegistered](registry, events.WithID("camel-casing-user-registered"))
    return err
}
```
