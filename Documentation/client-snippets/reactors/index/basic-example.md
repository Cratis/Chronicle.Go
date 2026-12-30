```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "fmt"
)

type RgCEmailConfirmed struct {
    Email string `json:"email"`
}

type RgCEmailNotificationsReactor struct{}

func (*RgCEmailNotificationsReactor) Confirmed(event RgCEmailConfirmed, ec events.Context) {
    fmt.Println("Confirmation sent to", event.Email, "at", ec.Occurred)
}

func registerRgCEmailNotificationsReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[RgCEmailConfirmed](registry, events.WithID("rg-c-email-confirmed")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*RgCEmailNotificationsReactor](registry, func() *RgCEmailNotificationsReactor { return &RgCEmailNotificationsReactor{} })
}
```
