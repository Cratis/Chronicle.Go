```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

func redactAccount(ctx context.Context, store *chronicle.EventStore, eventSourceID events.SourceID) error {
    return store.EventLog().RedactForEventSource(ctx, eventSourceID, "Account deletion requested")
}
```
