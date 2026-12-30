```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
    "fmt"
)

type RgGWelcomeEmailRequested struct {
    Email string `json:"email"`
}

type RgGSendWelcomeEmails struct{}

func (*RgGSendWelcomeEmails) Requested(event RgGWelcomeEmailRequested) {
    // Runs for events appended after this reactor was first registered.
    // It does not run for the history that was already in the event log.
    fmt.Println("Welcome", event.Email)
}

func registerRgGSendWelcomeEmails(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[RgGWelcomeEmailRequested](registry, events.WithID("rg-g-welcome-email-requested")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*RgGSendWelcomeEmails](registry, func() *RgGSendWelcomeEmails { return &RgGSendWelcomeEmails{} },
        reactors.StartAtTail())
}
```
