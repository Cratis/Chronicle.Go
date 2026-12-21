```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type ScenariosReactBookReturned struct {
    Isbn string `json:"isbn"`
}

type ScenariosReactNotificationService interface {
    NotifyNextInLine(ctx context.Context, bookID string) error
}

type ScenariosReactWaitlistNotifier struct {
    notifications ScenariosReactNotificationService
}

func (n *ScenariosReactWaitlistNotifier) BookReturned(ctx context.Context, event ScenariosReactBookReturned, ec events.Context) error {
    return n.notifications.NotifyNextInLine(ctx, string(ec.SourceID))
}

func registerScenariosReactWaitlistNotifier(registry *chronicle.Registry, notifications ScenariosReactNotificationService) error {
    if _, err := chronicle.RegisterEvent[ScenariosReactBookReturned](registry, events.WithID("scenarios-react-book-returned")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*ScenariosReactWaitlistNotifier](registry, func() *ScenariosReactWaitlistNotifier { return &ScenariosReactWaitlistNotifier{notifications: notifications} })
}
```
