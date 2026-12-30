```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type RgDWelcomeRequested struct {
    Email string `json:"email"`
}

type RgDSendWelcomeEmail struct{}

func (*RgDSendWelcomeEmail) Requested(event RgDWelcomeRequested) {

}

func registerRgDSendWelcomeEmail(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[RgDWelcomeRequested](registry, events.WithID("rg-d-welcome-requested")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*RgDSendWelcomeEmail](registry, func() *RgDSendWelcomeEmail { return &RgDSendWelcomeEmail{} },
        // For an already deployed reactor, use its existing stored observer id here.
        reactors.WithID("MyApp.Orders.SendWelcomeEmail"))
}
```
