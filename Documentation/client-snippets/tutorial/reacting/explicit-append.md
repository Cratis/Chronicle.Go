```go
import (
    "context"
    "fmt"

    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
    "github.com/cratis/chronicle.go/reactors"
)

type WaitlistNotifierExplicitAppend struct {
    eventLog      *eventsequences.Sequence
    notifications NotificationService
}

func (n *WaitlistNotifierExplicitAppend) BookReturned(ctx context.Context, event BookReturned, context events.Context) error {
    if err := n.notifications.NotifyNextInLine(ctx, context.SourceID); err != nil {
        return err
    }

    result, err := n.eventLog.Append(ctx, context.SourceID, WaitlistNotificationSent{})
    if err != nil {
        return err
    }
    if err := result.Err(); err != nil {
        return fmt.Errorf("notification for book %s was not recorded: %w", context.SourceID, err)
    }
    return nil
}

func registerWaitlistNotifierExplicitAppend(registry *chronicle.Registry, eventLog *eventsequences.Sequence, notifications NotificationService) error {
    return chronicle.RegisterReactor[*WaitlistNotifierExplicitAppend](registry,
        func() *WaitlistNotifierExplicitAppend {
            return &WaitlistNotifierExplicitAppend{eventLog: eventLog, notifications: notifications}
        },
        reactors.WithID("waitlist-notifier-explicit-append"))
}
```
