```go
import (
    "context"

    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type WaitlistNotifierWithBookTitle struct {
    notifications NotificationService
}

// A registered read model parameter is fetched by the event source id, so book is the Book this event happened to.
func (n *WaitlistNotifierWithBookTitle) BookReturned(ctx context.Context, event BookReturned, context events.Context, book *Book) error {
    return n.notifications.NotifyNextInLineAbout(ctx, context.SourceID, book.Title)
}

func registerWaitlistNotifierWithBookTitle(registry *chronicle.Registry, notifications NotificationService) error {
    return chronicle.RegisterReactor[*WaitlistNotifierWithBookTitle](registry,
        func() *WaitlistNotifierWithBookTitle { return &WaitlistNotifierWithBookTitle{notifications: notifications} },
        reactors.WithID("waitlist-notifier-with-book-title"))
}
```
