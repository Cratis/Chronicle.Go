```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
    "fmt"
)

type TrMixOrderShipped struct {
    PhoneNumber    string `json:"phoneNumber"`
    TrackingNumber string `json:"trackingNumber"`
}

func registerTrMixReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[TrMixOrderShipped](registry, events.WithID("tr-mix-order-shipped")); err != nil {
        return err
    }
    // Tags only label the reactor; they never filter which events it receives.
    return chronicle.RegisterReactorHandler(registry, "sms-notification",
        func(ctx context.Context, event TrMixOrderShipped) error {
            fmt.Println("SMS to", event.PhoneNumber)
            return nil
        },
        reactors.WithTags("Notifications", "SMS", "Customer"))
}
```
