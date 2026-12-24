```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
)

func inboxMessages(ctx context.Context, store *chronicle.EventStore) (projections.QueryResult, error) {
    return store.QueryProjection(ctx, `projection InboxMessages
  from MessageReceived`, events.SequenceID("inbox"))
}
```
