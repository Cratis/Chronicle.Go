```go
import (
    "context"

    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type WaitlistNotifierOnceOnly struct {
    notifications NotificationService
}

func (n *WaitlistNotifierOnceOnly) BookReturned(ctx context.Context, event BookReturned, context events.Context) error {
    return n.notifications.NotifyNextInLine(ctx, context.SourceID)
}

// A replay skips BookReturned, so a rebuild never notifies a member twice.
func registerWaitlistNotifierOnceOnly(registry *chronicle.Registry, notifications NotificationService) error {
    return chronicle.RegisterReactor[*WaitlistNotifierOnceOnly](registry,
        func() *WaitlistNotifierOnceOnly { return &WaitlistNotifierOnceOnly{notifications: notifications} },
        reactors.WithID("waitlist-notifier-once-only"), reactors.OnceOnly("BookReturned"))
}
```
