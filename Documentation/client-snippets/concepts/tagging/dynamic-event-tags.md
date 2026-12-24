```go
import (
    "time"
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type TaggingUserLoggedIn struct {
    UserID     string    `json:"userId"`
    LoggedInAt time.Time `json:"loggedInAt"`
}

func recordLogin(ctx context.Context, store *chronicle.EventStore, eventSourceID events.SourceID) error {
    // Tags passed at append time are added to the static tags of the event type, so the event
    // ends up with its type's tags plus "production" and "critical".
    _, err := store.EventLog().AppendWithMetadata(ctx, eventSourceID,
        TaggingUserLoggedIn{UserID: "user123", LoggedInAt: time.Now()},
        eventsequences.WithTags("production", "critical"))
    return err
}
```
