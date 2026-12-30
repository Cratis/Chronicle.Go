```go
import (
    "context"

    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type NotificationService interface {
    NotifyNextInLine(ctx context.Context, bookID events.SourceID) error
    NotifyNextInLineAbout(ctx context.Context, bookID events.SourceID, bookTitle string) error
}

type WaitlistNotifier struct {
    notifications NotificationService
}

// Chronicle discovers this method by its BookReturned parameter, not by its name.
func (n *WaitlistNotifier) BookReturned(ctx context.Context, event BookReturned, context events.Context) error {
    // context.SourceID is the book this happened to.
    return n.notifications.NotifyNextInLine(ctx, context.SourceID)
}

func registerWaitlistNotifier(registry *chronicle.Registry, notifications NotificationService) error {
    return chronicle.RegisterReactor[*WaitlistNotifier](registry,
        func() *WaitlistNotifier { return &WaitlistNotifier{notifications: notifications} },
        reactors.WithID("waitlist-notifier"))
}
```
