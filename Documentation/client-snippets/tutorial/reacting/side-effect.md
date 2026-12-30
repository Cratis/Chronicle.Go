```go
import (
    "context"

    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type WaitlistNotifierSideEffect struct {
    notifications NotificationService
}

// The returned event is appended to the event log for the same book.
func (n *WaitlistNotifierSideEffect) BookReturned(ctx context.Context, event BookReturned, context events.Context) (WaitlistNotificationSent, error) {
    if err := n.notifications.NotifyNextInLine(ctx, context.SourceID); err != nil {
        return WaitlistNotificationSent{}, err
    }
    return WaitlistNotificationSent{}, nil
}

func registerWaitlistNotifierSideEffect(registry *chronicle.Registry, notifications NotificationService) error {
    return chronicle.RegisterReactor[*WaitlistNotifierSideEffect](registry,
        func() *WaitlistNotifierSideEffect { return &WaitlistNotifierSideEffect{notifications: notifications} },
        reactors.WithID("waitlist-notifier-side-effect"), reactors.OnceOnly("BookReturned"))
}
```
