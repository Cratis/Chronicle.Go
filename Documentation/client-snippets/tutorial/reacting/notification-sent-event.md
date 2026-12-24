```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type WaitlistNotificationSent struct{}

func registerWaitlistNotificationSent(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[WaitlistNotificationSent](registry, events.WithID("waitlist-notification-sent"))
    return err
}
```
